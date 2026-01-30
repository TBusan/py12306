# -*- coding: utf-8 -*-
"""
优化工具模块
包含请求头随机化、智能间隔、缓存、监控等优化功能
"""

import random
import time
import hashlib
from collections import deque


# 常见的真实 User-Agent 列表
USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36',
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0',
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:120.0) Gecko/20100101 Firefox/120.0',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Safari/605.1.15',
    'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:121.0) Gecko/20100101 Firefox/121.0',
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Edge/120.0.0.0',
]

ACCEPT_LANGUAGES = [
    'zh-CN,zh;q=0.9,en;q=0.8',
    'zh-CN,zh;q=0.9',
    'zh-CN,zh;q=0.8,zh-TW;q=0.7,zh-HK;q=0.5,en-US;q=0.3,en;q=0.2',
]

ACCEPT_ENCODINGS = [
    'gzip, deflate, br',
    'gzip, deflate',
    'gzip, br, deflate',
]


class HeaderGenerator:
    """请求头随机生成器"""

    @staticmethod
    def generate_headers():
        """
        生成随机的 HTTP 请求头，降低被识别为机器人的风险
        """
        return {
            'User-Agent': random.choice(USER_AGENTS),
            'Accept': 'application/json, text/plain, */*',
            'Accept-Language': random.choice(ACCEPT_LANGUAGES),
            'Accept-Encoding': random.choice(ACCEPT_ENCODINGS),
            'Connection': 'keep-alive',
            'Referer': 'https://kyfw.12306.cn/otn/leftTicket/init',
            'Sec-Fetch-Dest': 'empty',
            'Sec-Fetch-Mode': 'cors',
            'Sec-Fetch-Site': 'same-origin',
        }


class AdaptiveInterval:
    """自适应请求间隔控制器"""

    def __init__(self, base_interval=1.0):
        """
        :param base_interval: 基础间隔时间（秒）
        """
        self.base_interval = base_interval
        self.min_interval = 0.2  # 最小间隔
        self.max_interval = 5.0  # 最大间隔
        self.response_times = deque(maxlen=100)  # 最近100次响应时间
        self.success_count = 0
        self.fail_count = 0
        self.consecutive_fails = 0  # 连续失败次数

    def calculate_interval(self, response_time=None, status_code=None):
        """
        根据响应时间和状态码自适应调整请求间隔
        :param response_time: 响应时间（秒）
        :param status_code: HTTP状态码
        :return: 应该等待的时间（秒）
        """
        # 记录响应时间
        if response_time is not None:
            self.response_times.append(response_time)

        # 根据状态码调整
        if status_code:
            if status_code == 429:  # Too Many Requests
                # 被限流，大幅增加间隔
                self.consecutive_fails += 1
                self.fail_count += 1
                interval = min(self.max_interval, self.base_interval * (1 + self.consecutive_fails * 2))
                return interval
            elif status_code == 403:  # Forbidden
                # 被禁止访问
                self.consecutive_fails += 1
                self.fail_count += 1
                interval = min(self.max_interval, self.base_interval * (1 + self.consecutive_fails * 3))
                return interval
            elif 500 <= status_code < 600:  # Server Error
                # 服务器错误，中等间隔
                self.consecutive_fails += 1
                self.fail_count += 1
                return self.base_interval * 2
            elif status_code == 200:  # Success
                # 成功，重置连续失败计数
                self.consecutive_fails = 0
                self.success_count += 1

                # 根据响应时间微调
                if response_time and response_time < 0.5:
                    # 响应快，可以稍微加快频率
                    return max(self.min_interval, self.base_interval * 0.7)
                elif response_time and response_time > 2.0:
                    # 响应慢，减慢频率
                    return min(self.max_interval, self.base_interval * 1.5)

        # 默认返回基础间隔加上随机扰动
        return self.base_interval + random.uniform(-0.1, 0.1)

    def get_success_rate(self):
        """获取成功率"""
        total = self.success_count + self.fail_count
        if total == 0:
            return 1.0
        return self.success_count / total


class TicketCache:
    """余票查询结果缓存"""

    def __init__(self, ttl=2.0):
        """
        :param ttl: 缓存有效期（秒）
        """
        self.cache = {}
        self.ttl = ttl
        self.timestamps = {}

    @staticmethod
    def get_cache_key(left_station, arrive_station, date, query_date=None):
        """
        生成缓存键
        :param left_station: 出发站
        :param arrive_station: 到达站
        :param date: 出发日期
        :param query_date: 查询日期（可选）
        """
        key_str = f"{left_station}_{arrive_station}_{date}"
        if query_date:
            key_str += f"_{query_date}"
        return hashlib.md5(key_str.encode()).hexdigest()

    def get(self, left_station, arrive_station, date, query_date=None):
        """
        获取缓存的数据
        """
        key = self.get_cache_key(left_station, arrive_station, date, query_date)
        if key in self.cache:
            timestamp = self.timestamps.get(key, 0)
            if time.time() - timestamp < self.ttl:
                return self.cache[key]
            else:
                # 缓存过期，删除
                del self.cache[key]
                del self.timestamps[key]
        return None

    def set(self, left_station, arrive_station, date, data, query_date=None):
        """
        设置缓存
        """
        key = self.get_cache_key(left_station, arrive_station, date, query_date)
        self.cache[key] = data
        self.timestamps[key] = time.time()

    def clear(self):
        """清空缓存"""
        self.cache.clear()
        self.timestamps.clear()

    def cleanup_expired(self):
        """清理过期缓存"""
        current_time = time.time()
        expired_keys = [
            key for key, timestamp in self.timestamps.items()
            if current_time - timestamp >= self.ttl
        ]
        for key in expired_keys:
            if key in self.cache:
                del self.cache[key]
            del self.timestamps[key]


class PerformanceMonitor:
    """性能监控器"""

    def __init__(self):
        self.metrics = {
            'query_count': 0,
            'success_count': 0,
            'fail_count': 0,
            'response_times': deque(maxlen=1000),
            'ticket_found': 0,
            'order_success': 0,
            'order_fail': 0,
        }
        self.start_time = time.time()

    def record_query(self, success, response_time):
        """记录查询结果"""
        self.metrics['query_count'] += 1
        if success:
            self.metrics['success_count'] += 1
        else:
            self.metrics['fail_count'] += 1
        self.metrics['response_times'].append(response_time)

    def record_ticket_found(self):
        """记录发现余票"""
        self.metrics['ticket_found'] += 1

    def record_order_result(self, success):
        """记录订单结果"""
        if success:
            self.metrics['order_success'] += 1
        else:
            self.metrics['order_fail'] += 1

    def get_stats(self):
        """获取统计数据"""
        response_times = list(self.metrics['response_times'])
        avg_time = sum(response_times) / len(response_times) if response_times else 0

        total_queries = self.metrics['query_count']
        success_rate = self.metrics['success_count'] / total_queries if total_queries > 0 else 0

        uptime = time.time() - self.start_time
        queries_per_second = total_queries / uptime if uptime > 0 else 0

        return {
            'total_queries': total_queries,
            'success_count': self.metrics['success_count'],
            'fail_count': self.metrics['fail_count'],
            'success_rate': success_rate,
            'avg_response_time': avg_time,
            'tickets_found': self.metrics['ticket_found'],
            'orders_success': self.metrics['order_success'],
            'orders_fail': self.metrics['order_fail'],
            'uptime': uptime,
            'queries_per_second': queries_per_second,
        }

    def reset(self):
        """重置统计数据"""
        self.metrics = {
            'query_count': 0,
            'success_count': 0,
            'fail_count': 0,
            'response_times': deque(maxlen=1000),
            'ticket_found': 0,
            'order_success': 0,
            'order_fail': 0,
        }
        self.start_time = time.time()


class AccountRotator:
    """账号轮询管理器"""

    def __init__(self, accounts):
        """
        :param accounts: 账号列表
        """
        self.accounts = accounts if accounts else []
        self.account_health = {}  # 账号健康度 (0-100)
        self.current_index = 0

        # 初始化健康度
        for acc in self.accounts:
            key = acc.get('key', acc.get('user_name', ''))
            self.account_health[key] = 100

    def get_next_account(self):
        """
        获取下一个健康可用的账号
        :return: 账号信息
        """
        if not self.accounts:
            return None

        # 筛选健康的账号（健康度 > 50）
        healthy_accounts = [
            acc for acc in self.accounts
            if self.account_health.get(acc.get('key', acc.get('user_name', '')), 100) > 50
        ]

        if healthy_accounts:
            # 从健康账号中随机选择（增加随机性）
            account = random.choice(healthy_accounts)
            return account
        else:
            # 所有账号都不健康，按顺序选择
            account = self.accounts[self.current_index % len(self.accounts)]
            self.current_index += 1
            return account

    def update_health(self, account_key, status_code):
        """
        更新账号健康度
        :param account_key: 账号标识
        :param status_code: HTTP状态码
        """
        if account_key not in self.account_health:
            self.account_health[account_key] = 100

        current_health = self.account_health[account_key]

        if status_code == 429 or status_code == 403:
            # 被限流或禁止，大幅降低健康度
            self.account_health[account_key] = max(0, current_health - 20)
        elif status_code == 200:
            # 成功，缓慢恢复健康度
            self.account_health[account_key] = min(100, current_health + 5)
        elif 400 <= status_code < 500:
            # 客户端错误，小幅降低健康度
            self.account_health[account_key] = max(0, current_health - 10)

    def get_health(self, account_key):
        """获取账号健康度"""
        return self.account_health.get(account_key, 100)


class TaskSharding:
    """任务分片器"""

    def __init__(self, node_id, total_nodes):
        """
        :param node_id: 当前节点ID (0 到 total_nodes-1)
        :param total_nodes: 总节点数
        """
        self.node_id = node_id
        self.total_nodes = total_nodes

    def get_assigned_jobs(self, all_jobs):
        """
        根据节点ID分配任务
        :param all_jobs: 所有任务列表
        :return: 当前节点负责的任务
        """
        assigned = []
        for i, job in enumerate(all_jobs):
            if i % self.total_nodes == self.node_id:
                assigned.append(job)
        return assigned

    def get_assigned_dates(self, job, all_dates):
        """
        根据节点ID分配日期
        :param job: 任务对象
        :param all_dates: 所有日期列表
        :return: 当前节点负责的日期
        """
        assigned = []
        for i, date in enumerate(all_dates):
            if i % self.total_nodes == self.node_id:
                assigned.append(date)
        return assigned

    def should_handle_job(self, job_index):
        """
        判断当前节点是否应该处理指定索引的任务
        :param job_index: 任务索引
        :return: 是否应该处理
        """
        return job_index % self.total_nodes == self.node_id
