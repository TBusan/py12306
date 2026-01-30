# -*- coding: utf-8 -*-
"""
异步查询任务模块
使用 asyncio + aiohttp 实现高性能并发查询
"""

from datetime import timedelta, datetime
import time
import asyncio

from py12306.app import app_available_check
from py12306.cluster.cluster import Cluster
from py12306.config import Config
from py12306.helpers.api import LEFT_TICKETS
from py12306.helpers.station import Station
from py12306.helpers.type import OrderSeatType, SeatType
from py12306.log.query_log import QueryLog
from py12306.helpers.func import *
from py12306.log.user_log import UserLog
from py12306.order.order import Order
from py12306.user.user import User
from py12306.helpers.event import Event
from py12306.helpers.optimize import AdaptiveInterval, TicketCache, PerformanceMonitor, AccountRotator
from py12306.helpers.async_request import AsyncRequest, ConcurrencyController


class AsyncJob:
    """
    异步查询任务
    使用 asyncio 实现高并发查询
    """

    id = 0
    is_alive = True
    job_name = None
    left_dates = []
    left_date = None
    stations = []
    left_station = ''
    arrive_station = ''
    left_station_code = ''
    arrive_station_code = ''
    from_time = timedelta(hours=0)
    to_time = timedelta(hours=24)

    account_key = 0
    allow_seats = []
    current_seat = None
    current_seat_name = ''
    current_order_seat = None
    allow_train_numbers = []
    except_train_numbers = []
    members = []
    member_num = 0
    member_num_take = 0
    passengers = []
    allow_less_member = False
    retry_time = 3

    interval = {}
    interval_additional = 0
    interval_additional_max = 5

    query = None
    cluster = None
    ticket_info = {}
    is_cdn = False
    query_time_out = 3
    INDEX_TICKET_NUM = 11
    INDEX_TRAIN_NUMBER = 3
    INDEX_TRAIN_NO = 2
    INDEX_LEFT_DATE = 13
    INDEX_LEFT_STATION = 6
    INDEX_ARRIVE_STATION = 7
    INDEX_ORDER_TEXT = 1
    INDEX_SECRET_STR = 0
    INDEX_LEFT_TIME = 8
    INDEX_ARRIVE_TIME = 9

    max_buy_time = 32

    # 优化组件
    adaptive_interval = None
    ticket_cache = None
    performance_monitor = None
    account_rotator = None
    concurrency_controller = None  # 并发控制器
    async_request = None          # 异步请求实例

    enable_smart_interval = True
    enable_cache = True
    enable_monitor = True
    enable_account_rotation = False

    def __init__(self, info, query, concurrency_controller=None):
        self.cluster = Cluster()
        self.query = query
        self.concurrency_controller = concurrency_controller
        self.init_data(info)
        self.update_interval()

        # 初始化异步请求实例
        max_concurrent = Config().QUERY_CONCURRENT_LIMIT if hasattr(Config(), 'QUERY_CONCURRENT_LIMIT') else 50
        self.async_request = AsyncRequest(max_concurrent=max_concurrent, timeout=self.query_time_out)

        # 初始化优化组件
        base_interval = get_interval_num(self.interval) if self.interval else 1.0
        if self.enable_smart_interval and Config().ENABLE_SMART_INTERVAL:
            self.adaptive_interval = AdaptiveInterval(base_interval=base_interval)
        if self.enable_cache and Config().ENABLE_QUERY_CACHE:
            self.ticket_cache = TicketCache(ttl=2.0)
        if self.enable_monitor and Config().ENABLE_PERFORMANCE_MONITOR:
            self.performance_monitor = PerformanceMonitor()
        if Config().USER_ACCOUNTS and len(Config().USER_ACCOUNTS) > 1:
            self.account_rotator = AccountRotator(Config().USER_ACCOUNTS)

    def init_data(self, info):
        self.id = md5(info)
        self.left_dates = info.get('left_dates')
        self.stations = info.get('stations')
        self.stations = [self.stations] if isinstance(self.stations, dict) else self.stations
        if not self.job_name:
            self.job_name = info.get('job_name',
                                     '{} -> {}'.format(self.stations[0]['left'], self.stations[0]['arrive']))

        self.account_key = str(info.get('account_key'))
        self.allow_seats = info.get('seats')
        self.allow_train_numbers = info.get('train_numbers')
        self.except_train_numbers = info.get('except_train_numbers')
        self.members = list(map(str, info.get('members')))
        self.member_num = len(self.members)
        self.member_num_take = self.member_num
        self.allow_less_member = bool(info.get('allow_less_member'))
        period = info.get('period')
        if isinstance(period, dict):
            if 'from' in period:
                parts = period['from'].split(':')
                if len(parts) == 2:
                    self.from_time = timedelta(hours=int(parts[0]), seconds=int(parts[1]))
            if 'to' in period:
                parts = period['to'].split(':')
                if len(parts) == 2:
                    self.to_time = timedelta(hours=int(parts[0]), seconds=int(parts[1]))

    def update_interval(self):
        self.interval = self.query.interval

    async def run(self):
        """异步运行主循环"""
        # 初始化异步请求 session
        await self.async_request.init_session()
        try:
            await self.start()
        finally:
            await self.async_request.close_session()

    async def start(self):
        """
        异步处理单个任务
        根据日期循环查询
        """
        while self.is_alive:
            app_available_check()
            QueryLog.print_job_start(self.job_name)

            # 并发查询所有站点和日期
            tasks = []
            for station in self.stations:
                self.refresh_station(station)
                for date in self.left_dates:
                    tasks.append(self.query_by_date_async(date))

            # 并发执行所有查询
            results = await asyncio.gather(*tasks, return_exceptions=True)

            # 处理结果
            for i, response in enumerate(results):
                if not isinstance(response, Exception):
                    await self.handle_response_async(response)
                    if not self.is_alive:
                        break
                    await self.safe_stay_async()

            if not Config().QUERY_JOB_THREAD_ENABLED:
                QueryLog.add_quick_log('').flush(publish=False)
                break
            else:
                QueryLog.add_log('\n').flush(sep='\t\t', publish=False)

            if Const.IS_TEST:
                return

    def judge_date_legal(self, date):
        date_now = datetime.now()
        date_query = datetime.strptime(str(date), "%Y-%m-%d")
        diff = (date_query - date_now).days
        if date_now.day == date_query.day:
            diff = 0
        if diff < 0:
            msg = '乘车日期错误，比当前时间还早！！'
            QueryLog.add_quick_log(msg).flush(publish=False)
            raise RuntimeError(msg)
        elif diff > self.max_buy_time:
            msg = '乘车日期错误，超出一个月预售期！！'
            QueryLog.add_quick_log(msg).flush(publish=False)
            raise RuntimeError(msg)
        else:
            return date_query.strftime("%Y-%m-%d")

    async def query_by_date_async(self, date):
        """
        异步查询指定日期的余票
        """
        date = self.judge_date_legal(date)

        # 检查缓存
        if self.enable_cache and self.ticket_cache:
            cached_data = self.ticket_cache.get(self.left_station, self.arrive_station, date)
            if cached_data is not None:
                QueryLog.add_log('[缓存] 使用缓存的查询结果')
                return cached_data

        from py12306.helpers.cdn import Cdn
        QueryLog.add_log(('\n' if not is_main_thread() else '') + QueryLog.MESSAGE_QUERY_START_BY_DATE.format(
            date, self.left_station, self.arrive_station))

        url = LEFT_TICKETS.get('url').format(
            left_date=date,
            left_station=self.left_station_code,
            arrive_station=self.arrive_station_code,
            type=self.query.api_type
        )

        # 使用异步请求
        if Config.is_cdn_enabled() and Cdn().is_ready:
            self.is_cdn = True
            cdn_url = url.replace('kyfw.12306.cn', Cdn().get_cdn())
            response = await self.async_request.cdn_request(url, cdn_url, allow_redirects=False)
        else:
            self.is_cdn = False
            response = await self.async_request.get(url, allow_redirects=False)

        # 缓存成功的响应
        if self.enable_cache and self.ticket_cache and response.status_code == 200:
            self.ticket_cache.set(self.left_station, self.arrive_station, date, response)

        return response

    async def handle_response_async(self, response):
        """
        异步处理响应
        """
        results = await self.get_results_async(response)
        if not results:
            return False

        for result in results:
            self.ticket_info = ticket_info = result.split('|')
            if not self.is_trains_number_valid():
                continue

            train_no = self.get_info_of_train_number()
            ticket_num = self.get_info_of_ticket_num()
            order_text = self.get_info_of_order_text()

            # 打印车次信息
            QueryLog.add_log(QueryLog.MESSAGE_QUERY_LOG_OF_EVERY_TRAIN.format(train_no))

            # 检查是否有硬座或无座配置
            has_hard_seat_or_no_seat = self.allow_seats and any(s in ['硬座', '无座'] for s in self.allow_seats)

            # 原始逻辑：is_has_ticket 检查
            if not self.is_has_ticket(ticket_info):
                # 如果配置了硬座或无座，跳过 is_has_ticket 检查，直接检查座位
                if has_hard_seat_or_no_seat:
                    QueryLog.add_log(f'[检测] 车次 {train_no} 状态: {ticket_num} / {order_text}，检查硬座/无座...')
                else:
                    QueryLog.add_log(f'[跳过] 车次 {train_no} 状态: {ticket_num} / {order_text}')
                    continue

            allow_seats = self.allow_seats if self.allow_seats else list(Config.SEAT_TYPES.values())
            self.handle_seats(allow_seats, ticket_info)
            if not self.is_alive:
                return

    async def get_results_async(self, response):
        """
        异步解析查询返回结果
        """
        # 记录性能监控
        if self.enable_monitor and self.performance_monitor:
            response_time = response.elapsed.total_seconds() if hasattr(response, 'elapsed') else 0
            is_success = response.status_code == 200
            self.performance_monitor.record_query(is_success, response_time)

        if response.status_code != 200:
            QueryLog.print_query_error(response.reason, response.status_code)
            if self.interval_additional < self.interval_additional_max:
                self.interval_additional += self.interval.get('min')
        else:
            self.interval_additional = 0

        # 添加调试日志
        try:
            json_data = await response.json_async(default={})
            QueryLog.add_log(f'[调试] HTTP {response.status_code}, 数据大小: {len(str(json_data))} 字节')

            if 'data' not in json_data:
                QueryLog.add_quick_log('[调试] 响应中没有 data 字段!')
                QueryLog.add_quick_log(f'[调试] 响应内容: {str(json_data)[:200]}').flush()
                return False

            if 'result' not in json_data['data']:
                QueryLog.add_quick_log('[调试] data 中没有 result 字段!')
                QueryLog.add_quick_log(f'[调试] data内容: {str(json_data["data"])[:200]}').flush()
                return False

            result = json_data.get('data.result')
            if result:
                QueryLog.add_log(f'[调试] 解析成功，车次数量: {len(result)}')
            else:
                QueryLog.add_quick_log('[调试] result 为空或 False')
        except Exception as e:
            QueryLog.add_quick_log(f'[调试] 异步JSON解析失败: {str(e)}')
            return False

        return result if result else False

    def handle_seats(self, allow_seats, ticket_info):
        """处理座位逻辑（同步）"""
        for seat in allow_seats:
            self.set_seat(seat)
            ticket_of_seat = ticket_info[self.current_seat]

            # 打印所有配置座位的余票状态
            train_no = self.get_info_of_train_number()
            QueryLog.add_log(f'[座位] {train_no} - {seat}: {ticket_of_seat}')

            if not self.is_has_ticket_by_seat(ticket_of_seat):
                continue
            QueryLog.print_ticket_seat_available(
                left_date=self.get_info_of_left_date(),
                train_number=self.get_info_of_train_number(),
                seat_type=seat,
                rest_num=ticket_of_seat
            )
            if not self.is_member_number_valid(ticket_of_seat):
                if self.allow_less_member:
                    self.member_num_take = int(ticket_of_seat)
                    QueryLog.print_ticket_num_less_than_specified(ticket_of_seat, self)
                else:
                    QueryLog.add_quick_log(
                        QueryLog.MESSAGE_GIVE_UP_CHANCE_CAUSE_TICKET_NUM_LESS_THAN_SPECIFIED
                    ).flush()
                    continue
            if Const.IS_TEST:
                return

            # 检查完成 开始提交订单
            QueryLog.print_ticket_available(
                left_date=self.get_info_of_left_date(),
                train_number=self.get_info_of_train_number(),
                rest_num=ticket_of_seat
            )
            if User.is_empty():
                QueryLog.add_quick_log(QueryLog.MESSAGE_USER_IS_EMPTY_WHEN_DO_ORDER.format(self.retry_time))
                return stay_second(self.retry_time)

            user = self.get_user()
            if not user:
                QueryLog.add_quick_log(QueryLog.MESSAGE_ORDER_USER_IS_EMPTY.format(self.retry_time))
                return stay_second(self.retry_time)

            lock_id = Cluster.KEY_LOCK_DO_ORDER + '_' + user.key
            if Config().is_cluster_enabled():
                if self.cluster.get_lock(lock_id, Cluster.lock_do_order_time,
                                         {'node': self.cluster.node_name}):
                    order_result = self.do_order(user)
                    if not order_result:
                        self.cluster.release_lock(lock_id)
                else:
                    QueryLog.add_quick_log(
                        QueryLog.MESSAGE_SKIP_ORDER.format(
                            self.cluster.get_lock_info(lock_id).get('node'),
                            user.user_name
                        )
                    )
                    stay_second(self.retry_time)
            else:
                order_result = self.do_order(user)

            if order_result:
                Event().job_destroy({'name': self.job_name})

    def do_order(self, user):
        """执行订单（同步）"""
        self.check_passengers()
        order = Order(user=user, query=self)
        return order.order()

    def is_has_ticket(self, ticket_info):
        return self.get_info_of_ticket_num() == 'Y' and self.get_info_of_order_text() == '预订'

    def is_has_ticket_by_seat(self, seat):
        return seat != '' and seat != '无' and seat != '*'

    def is_trains_number_valid(self):
        train_left_time = self.get_info_of_train_left_time()
        time_parts = train_left_time.split(':')
        left_time = timedelta(hours=int(time_parts[0]), seconds=int(time_parts[1]))
        if left_time < self.from_time or left_time > self.to_time:
            return False
        if self.except_train_numbers:
            return self.get_info_of_train_number().upper() not in map(str.upper, self.except_train_numbers)
        if self.allow_train_numbers:
            return self.get_info_of_train_number().upper() in map(str.upper, self.allow_train_numbers)
        return True

    def is_member_number_valid(self, seat):
        return seat == '有' or self.member_num <= int(seat)

    def destroy(self):
        """退出任务"""
        from py12306.query.query import Query
        self.is_alive = False
        QueryLog.add_quick_log(QueryLog.MESSAGE_QUERY_JOB_BEING_DESTROY.format(self.job_name)).flush()
        # 需要从 jobs 列表中移除（但这需要在 Query 类中实现）

    async def safe_stay_async(self):
        """异步等待"""
        if self.enable_smart_interval and self.adaptive_interval:
            interval = self.adaptive_interval.calculate_interval()
            QueryLog.add_stay_log(f'[智能] {interval:.2f}s')
            await asyncio.sleep(interval)
        else:
            origin_interval = get_interval_num(self.interval)
            interval = origin_interval + self.interval_additional
            QueryLog.add_stay_log(
                '%s + %s' % (origin_interval, self.interval_additional) if self.interval_additional else origin_interval
            )
            await asyncio.sleep(interval)

    def set_passengers(self, passengers):
        UserLog.print_user_passenger_init_success(passengers)
        self.passengers = passengers

    def set_seat(self, seat):
        self.current_seat_name = seat
        self.current_seat = SeatType.dicts.get(seat)
        self.current_order_seat = OrderSeatType.dicts.get(seat)

    def get_user(self):
        # 如果启用了账号轮询且支持多账号
        if self.enable_account_rotation and self.account_rotator:
            account = self.account_rotator.get_next_account()
            if account:
                return User.get_user(str(account.get('key', '')))
        # 使用指定的账号
        user = User.get_user(self.account_key)
        return user

    def check_passengers(self):
        if not self.passengers:
            QueryLog.add_quick_log(QueryLog.MESSAGE_CHECK_PASSENGERS.format(self.job_name)).flush()
            passengers = User.get_passenger_for_members(self.members, self.account_key)
            if passengers:
                self.set_passengers(passengers)
            else:
                self.destroy()
        return True

    def refresh_station(self, station):
        self.left_station = station.get('left')
        self.arrive_station = station.get('arrive')
        self.left_station_code = Station.get_station_key_by_name(self.left_station)
        self.arrive_station_code = Station.get_station_key_by_name(self.arrive_station)

    # 便利方法
    def get_info_of_left_date(self):
        return self.ticket_info[self.INDEX_LEFT_DATE]

    def get_info_of_ticket_num(self):
        return self.ticket_info[self.INDEX_TICKET_NUM]

    def get_info_of_train_number(self):
        return self.ticket_info[self.INDEX_TRAIN_NUMBER]

    def get_info_of_train_no(self):
        return self.ticket_info[self.INDEX_TRAIN_NO]

    def get_info_of_left_station(self):
        return Station.get_station_name_by_key(self.ticket_info[self.INDEX_LEFT_STATION])

    def get_info_of_arrive_station(self):
        return Station.get_station_name_by_key(self.ticket_info[self.INDEX_ARRIVE_STATION])

    def get_info_of_order_text(self):
        return self.ticket_info[self.INDEX_ORDER_TEXT]

    def get_info_of_secret_str(self):
        return self.ticket_info[self.INDEX_SECRET_STR]

    def get_info_of_train_left_time(self):
        return self.ticket_info[self.INDEX_LEFT_TIME]

    def get_info_of_train_arrive_time(self):
        return self.ticket_info[self.INDEX_ARRIVE_TIME]

    async def close(self):
        """关闭资源"""
        # session 已在 run() 方法的 finally 块中关闭
        pass
