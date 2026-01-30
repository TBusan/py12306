from datetime import timedelta
from datetime import datetime
import time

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


class Job:
    """
    查询任务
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
    member_num_take = 0  # 最终提交的人数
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
    INDEX_LEFT_STATION = 6  # 4 5 始发 终点
    INDEX_ARRIVE_STATION = 7
    INDEX_ORDER_TEXT = 1  # 下单文字
    INDEX_SECRET_STR = 0
    INDEX_LEFT_TIME = 8
    INDEX_ARRIVE_TIME = 9

    max_buy_time = 32

    # 优化组件
    adaptive_interval = None  # 自适应间隔控制器
    ticket_cache = None       # 余票缓存
    performance_monitor = None  # 性能监控器
    account_rotator = None    # 账号轮询器
    enable_smart_interval = True   # 是否启用智能间隔
    enable_cache = True            # 是否启用缓存
    enable_monitor = True          # 是否启用监控
    enable_account_rotation = False # 是否启用账号轮询（注意：会改变指定的下单账号）

    def __init__(self, info, query):
        self.cluster = Cluster()
        self.query = query
        self.init_data(info)
        self.update_interval()

        # 初始化优化组件
        base_interval = get_interval_num(self.interval) if self.interval else 1.0
        if self.enable_smart_interval and Config().ENABLE_SMART_INTERVAL:
            self.adaptive_interval = AdaptiveInterval(base_interval=base_interval)
        if self.enable_cache and Config().ENABLE_QUERY_CACHE:
            self.ticket_cache = TicketCache(ttl=2.0)  # 2秒缓存
        if self.enable_monitor and Config().ENABLE_PERFORMANCE_MONITOR:
            self.performance_monitor = PerformanceMonitor()
        # 初始化账号轮询器（如果启用了多账号）
        if Config().USER_ACCOUNTS and len(Config().USER_ACCOUNTS) > 1:
            self.account_rotator = AccountRotator(Config().USER_ACCOUNTS)

    def init_data(self, info):
        self.id = md5(info)
        self.left_dates = info.get('left_dates')
        self.stations = info.get('stations')
        self.stations = [self.stations] if isinstance(self.stations, dict) else self.stations
        if not self.job_name:  # name 不能被修改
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
                    self.from_time = timedelta(
                        hours=int(parts[0]), seconds=int(parts[1]))
            if 'to' in period:
                parts = period['to'].split(':')
                if len(parts) == 2:
                    self.to_time = timedelta(
                        hours=int(parts[0]), seconds=int(parts[1]))

    def update_interval(self):
        self.interval = self.query.interval

    def run(self):
        self.start()

    def start(self):
        """
        处理单个任务
        根据日期循环查询, 展示处理时间
        :param job:
        :return:
        """
        while True and self.is_alive:
            app_available_check()
            QueryLog.print_job_start(self.job_name)
            for station in self.stations:
                self.refresh_station(station)
                for date in self.left_dates:
                    self.left_date = date
                    response = self.query_by_date(date)
                    self.handle_response(response)
                    QueryLog.add_query_time_log(time=response.elapsed.total_seconds(), is_cdn=self.is_cdn)
                    if not self.is_alive: return
                    self.safe_stay()
                    if is_main_thread():
                        QueryLog.flush(sep='\t\t', publish=False)
            if not Config().QUERY_JOB_THREAD_ENABLED:
                QueryLog.add_quick_log('').flush(publish=False)
                break
            else:
                QueryLog.add_log('\n').flush(sep='\t\t', publish=False)
            if Const.IS_TEST: return

    def judge_date_legal(self, date):
        date_now = datetime.datetime.now()
        date_query = datetime.datetime.strptime(str(date), "%Y-%m-%d")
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

    def query_by_date(self, date):
        """
        通过日期进行查询（支持缓存）
        :return:
        """
        date = self.judge_date_legal(date)

        # 检查缓存
        if self.enable_cache and self.ticket_cache:
            cached_data = self.ticket_cache.get(
                self.left_station, self.arrive_station, date
            )
            if cached_data is not None:
                QueryLog.add_log('[缓存] 使用缓存的查询结果')
                return cached_data

        from py12306.helpers.cdn import Cdn
        QueryLog.add_log(('\n' if not is_main_thread() else '') + QueryLog.MESSAGE_QUERY_START_BY_DATE.format(date,
                                                                                                              self.left_station,
                                                                                                              self.arrive_station))
        url = LEFT_TICKETS.get('url').format(left_date=date, left_station=self.left_station_code,
                                             arrive_station=self.arrive_station_code, type=self.query.api_type)
        if Config.is_cdn_enabled() and Cdn().is_ready:
            self.is_cdn = True
            response = self.query.session.cdn_request(url, timeout=self.query_time_out, allow_redirects=False)
        else:
            self.is_cdn = False
            response = self.query.session.get(url, timeout=self.query_time_out, allow_redirects=False)

        # 缓存成功的响应
        if self.enable_cache and self.ticket_cache and response.status_code == 200:
            self.ticket_cache.set(
                self.left_station, self.arrive_station, date, response
            )

        return response

    def handle_response(self, response):
        """
        错误判断
        余票判断
        小黑屋判断
        座位判断
        乘车人判断
        :param result:
        :return:
        """
        results = self.get_results(response)
        if not results:
            return False
        for result in results:
            self.ticket_info = ticket_info = result.split('|')
            if not self.is_trains_number_valid():  # 车次是否有效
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

            allow_seats = self.allow_seats if self.allow_seats else list(
                Config.SEAT_TYPES.values())  # 未设置 则所有可用 TODO  合法检测
            self.handle_seats(allow_seats, ticket_info)
            if not self.is_alive: return

    def handle_seats(self, allow_seats, ticket_info):
        """处理座位检查"""
        for seat in allow_seats:  # 检查座位是否有票
            self.set_seat(seat)
            ticket_of_seat = ticket_info[self.current_seat]

            # 打印所有配置座位的余票状态
            train_no = self.get_info_of_train_number()
            QueryLog.add_log(f'[座位] {train_no} - {seat}: {ticket_of_seat}')

            if not self.is_has_ticket_by_seat(ticket_of_seat):  # 座位是否有效
                continue
            QueryLog.print_ticket_seat_available(left_date=self.get_info_of_left_date(),
                                                 train_number=self.get_info_of_train_number(), seat_type=seat,
                                                 rest_num=ticket_of_seat)
            if not self.is_member_number_valid(ticket_of_seat):  # 乘车人数是否有效
                if self.allow_less_member:
                    self.member_num_take = int(ticket_of_seat)
                    QueryLog.print_ticket_num_less_than_specified(ticket_of_seat, self)
                else:
                    QueryLog.add_quick_log(
                        QueryLog.MESSAGE_GIVE_UP_CHANCE_CAUSE_TICKET_NUM_LESS_THAN_SPECIFIED).flush()
                    continue
            if Const.IS_TEST: return
            # 检查完成 开始提交订单
            QueryLog.print_ticket_available(left_date=self.get_info_of_left_date(),
                                            train_number=self.get_info_of_train_number(),
                                            rest_num=ticket_of_seat)
            if User.is_empty():
                QueryLog.add_quick_log(QueryLog.MESSAGE_USER_IS_EMPTY_WHEN_DO_ORDER.format(self.retry_time))
                return stay_second(self.retry_time)

            order_result = False
            user = self.get_user()
            if not user:
                QueryLog.add_quick_log(QueryLog.MESSAGE_ORDER_USER_IS_EMPTY.format(self.retry_time))
                return stay_second(self.retry_time)

            lock_id = Cluster.KEY_LOCK_DO_ORDER + '_' + user.key
            if Config().is_cluster_enabled():
                if self.cluster.get_lock(lock_id, Cluster.lock_do_order_time,
                                         {'node': self.cluster.node_name}):  # 获得下单锁
                    order_result = self.do_order(user)
                    if not order_result:  # 下单失败，解锁
                        self.cluster.release_lock(lock_id)
                else:
                    QueryLog.add_quick_log(
                        QueryLog.MESSAGE_SKIP_ORDER.format(self.cluster.get_lock_info(lock_id).get('node'),
                                                           user.user_name))
                    stay_second(self.retry_time)  # 防止过多重复
            else:
                order_result = self.do_order(user)

            # 任务已成功 通知集群停止任务
            if order_result:
                Event().job_destroy({'name': self.job_name})

    def do_order(self, user):
        self.check_passengers()
        order = Order(user=user, query=self)
        return order.order()

    def get_results(self, response):
        """
        解析查询返回结果
        :param response:
        :return:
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
            json_data = response.json()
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
            QueryLog.add_quick_log(f'[调试] JSON 解析失败: {str(e)}')
            return False

        return result if result else False

    def is_has_ticket(self, ticket_info):
        return self.get_info_of_ticket_num() == 'Y' and self.get_info_of_order_text() == '预订'

    def is_has_ticket_by_seat(self, seat):
        return seat != '' and seat != '无' and seat != '*'

    def is_trains_number_valid(self):
        train_left_time = self.get_info_of_train_left_time()
        time_parts = train_left_time.split(':')
        left_time = timedelta(
            hours=int(time_parts[0]), seconds=int(time_parts[1]))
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
        """
        退出任务
        :return:
        """
        from py12306.query.query import Query
        self.is_alive = False
        QueryLog.add_quick_log(QueryLog.MESSAGE_QUERY_JOB_BEING_DESTROY.format(self.job_name)).flush()
        # sys.exit(1) # 无法退出线程...
        # 手动移出jobs 防止单线程死循环
        index = Query().jobs.index(self)
        Query().jobs.pop(index)

    def safe_stay(self):
        if self.enable_smart_interval and self.adaptive_interval:
            # 使用智能自适应间隔
            interval = self.adaptive_interval.calculate_interval()
            QueryLog.add_stay_log(f'[智能] {interval:.2f}s')
            stay_second(interval)
        else:
            # 使用原始间隔计算方式
            origin_interval = get_interval_num(self.interval)
            interval = origin_interval + self.interval_additional
            QueryLog.add_stay_log(
                '%s + %s' % (origin_interval, self.interval_additional) if self.interval_additional else origin_interval)
            stay_second(interval)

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
            # 获取健康的账号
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
            else:  # 退出当前查询任务
                self.destroy()
        return True

    def refresh_station(self, station):
        self.left_station = station.get('left')
        self.arrive_station = station.get('arrive')
        self.left_station_code = Station.get_station_key_by_name(self.left_station)
        self.arrive_station_code = Station.get_station_key_by_name(self.arrive_station)

    # 提供一些便利方法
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
