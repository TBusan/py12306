from base64 import b64decode
from py12306.config import Config
from py12306.cluster.cluster import Cluster
from py12306.app import app_available_check
from py12306.helpers.func import *
from py12306.helpers.request import Request
from py12306.log.query_log import QueryLog
from py12306.query.job import Job
from py12306.query.async_job import AsyncJob
from py12306.helpers.api import API_QUERY_INIT_PAGE, API_GET_BROWSER_DEVICE_ID
from py12306.helpers.optimize import TaskSharding
import asyncio


@singleton
class Query:
    """
    余票查询

    """
    jobs = []
    query_jobs = []
    session = {}

    # 查询间隔
    interval = {}
    cluster = None

    is_in_thread = False
    retry_time = 3
    is_ready = False
    api_type = None  # Query api url, Current know value  leftTicket/queryX | leftTicket/queryZ

    # 异步模式支持
    is_async_mode = False
    concurrency_controller = None
    async_jobs = []  # 异步任务列表

    def __init__(self):
        self.session = Request()
        self.request_device_id()
        self.cluster = Cluster()
        self.update_query_interval()
        self.update_query_jobs()
        self.get_query_api_type()

    def update_query_interval(self, auto=False):
        self.interval = init_interval_by_number(Config().QUERY_INTERVAL)
        if auto:
            jobs_do(self.jobs, 'update_interval')

    def update_query_jobs(self, auto=False):
        self.query_jobs = Config().QUERY_JOBS
        if auto:
            QueryLog.add_quick_log(QueryLog.MESSAGE_JOBS_DID_CHANGED).flush()
            self.refresh_jobs()
            if not Config().is_slave():
                jobs_do(self.jobs, 'check_passengers')

    @classmethod
    def run(cls):
        self = cls()
        app_available_check()
        self.start()
        pass

    @classmethod
    def check_before_run(cls):
        self = cls()
        self.init_jobs()
        self.is_ready = True

    def start(self):
        """
        启动查询
        支持同步和异步两种模式
        """
        # 检查是否启用异步模式
        if hasattr(Config(), 'QUERY_ASYNC_ENABLED') and Config().QUERY_ASYNC_ENABLED:
            self.is_async_mode = True
            QueryLog.add_quick_log('=== 启用异步高并发查询模式 ===').flush()
            return asyncio.run(self.start_async())

        # 同步模式（原有逻辑）
        QueryLog.init_data()
        stay_second(3)
        while True:
            if Config().QUERY_JOB_THREAD_ENABLED:
                if not self.is_in_thread:
                    self.is_in_thread = True
                    create_thread_and_run(jobs=self.jobs, callback_name='run', wait=Const.IS_TEST)
                if Const.IS_TEST: return
                stay_second(self.retry_time)
            else:
                if not self.jobs: break
                self.is_in_thread = False
                jobs_do(self.jobs, 'run')
                if Const.IS_TEST: return

    async def start_async(self):
        """
        异步模式启动
        使用 asyncio 实现高并发查询
        """
        from py12306.helpers.async_request import ConcurrencyController

        QueryLog.init_data()
        QueryLog.add_quick_log('正在初始化异步查询...').flush()

        # 初始化并发控制器
        max_concurrent = Config().QUERY_CONCURRENT_LIMIT if hasattr(Config(), 'QUERY_CONCURRENT_LIMIT') else 50
        self.concurrency_controller = ConcurrencyController(max_concurrent=max_concurrent)

        # 初始化异步任务
        await self.init_async_jobs()

        QueryLog.add_quick_log(f'=== 异步查询已启动，并发数: {max_concurrent} ===').flush()
        stay_second(2)

        # 启动所有异步任务
        while self.async_jobs:
            # 并发执行所有任务
            tasks = []
            for job in self.async_jobs:
                if job.is_alive:
                    tasks.append(job.run())

            if not tasks:
                break

            # 并发执行所有任务
            await asyncio.gather(*tasks, return_exceptions=True)

            if Const.IS_TEST:
                return

            # 如果不是多线程模式，执行一次后退出
            if not Config().QUERY_JOB_THREAD_ENABLED:
                break

            await asyncio.sleep(self.retry_time)

        # 关闭所有异步任务
        for job in self.async_jobs:
            await job.close()

    async def init_async_jobs(self):
        """初始化异步任务列表"""
        self.async_jobs = []

        # 任务分片支持
        sharding_enabled = hasattr(Config(), 'QUERY_JOB_SHARDING_ENABLED') and Config().QUERY_JOB_SHARDING_ENABLED

        if sharding_enabled:
            node_id = Config().NODE_SHARDING
            total_nodes = Config().NODE_COUNT
            sharding = TaskSharding(node_id=node_id, total_nodes=total_nodes)

            for i, job_info in enumerate(self.query_jobs):
                if sharding.should_handle_job(i):
                    job = AsyncJob(info=job_info, query=self, concurrency_controller=self.concurrency_controller)
                    self.async_jobs.append(job)
                else:
                    QueryLog.add_quick_log(f'[分片] 跳过任务 {i} (由节点 {i % total_nodes} 处理)').flush()
        else:
            for job_info in self.query_jobs:
                job = AsyncJob(info=job_info, query=self, concurrency_controller=self.concurrency_controller)
                self.async_jobs.append(job)

        QueryLog.print_init_jobs(jobs=self.async_jobs)

    def refresh_jobs(self):
        """
        更新任务
        :return:
        """
        allow_jobs = []
        for job in self.query_jobs:
            id = md5(job)
            job_ins = objects_find_object_by_key_value(self.jobs, 'id', id)  # [1 ,2]
            if not job_ins:
                job_ins = self.init_job(job)
                if Config().QUERY_JOB_THREAD_ENABLED:  # 多线程重新添加
                    create_thread_and_run(jobs=job_ins, callback_name='run', wait=Const.IS_TEST)
            allow_jobs.append(job_ins)

        for job in self.jobs:  # 退出已删除 Job
            if job not in allow_jobs: job.destroy()

        QueryLog.print_init_jobs(jobs=self.jobs)

    def init_jobs(self):
        # 任务分片支持
        sharding_enabled = Config().QUERY_JOB_SHARDING_ENABLED
        if sharding_enabled:
            node_id = Config().NODE_SHARDING_ID
            total_nodes = Config().NODE_COUNT
            sharding = TaskSharding(node_id=node_id, total_nodes=total_nodes)

            # 只初始化分配给当前节点的任务
            for i, job in enumerate(self.query_jobs):
                if sharding.should_handle_job(i):
                    self.init_job(job)
                else:
                    QueryLog.add_quick_log(f'[分片] 跳过任务 {i} (由节点 {i % total_nodes} 处理)').flush()
        else:
            # 初始化所有任务
            for job in self.query_jobs:
                self.init_job(job)
        QueryLog.print_init_jobs(jobs=self.jobs)

    def init_job(self, job):
        job = Job(info=job, query=self)
        self.jobs.append(job)
        return job

    def request_device_id(self, force_renew = False, retry_count=0):
        """
        获取加密后的浏览器特征 ID
        :return:
        """
        max_retries = 3  # 最大重试次数
        expire_time =  self.session.cookies.get('RAIL_EXPIRATION')
        if not force_renew and expire_time and int(expire_time) - time_int_ms() > 0:
            return
        if 'pjialin' not in API_GET_BROWSER_DEVICE_ID:
            return self.request_device_id2(retry_count=retry_count)
        response = self.session.get(API_GET_BROWSER_DEVICE_ID)
        if response.status_code == 200:
            try:
                result = json.loads(response.text)
                response = self.session.get(b64decode(result['id']).decode())
                if response.text.find('callbackFunction') >= 0:
                    result = response.text[18:-2]
                result = json.loads(result)
                if not Config().is_cache_rail_id_enabled():
                    self.session.cookies.update({
                        'RAIL_EXPIRATION': result.get('exp'),
                        'RAIL_DEVICEID': result.get('dfp'),
                    })
                else:
                    self.session.cookies.update({
                        'RAIL_EXPIRATION': Config().RAIL_EXPIRATION,
                        'RAIL_DEVICEID': Config().RAIL_DEVICEID,
                    })
            except:
                if retry_count < max_retries:
                    return self.request_device_id(force_renew, retry_count + 1)
        else:
            if retry_count < max_retries:
                return self.request_device_id(force_renew, retry_count + 1)

    def request_device_id2(self, retry_count=0):
        max_retries = 3  # 最大重试次数
        headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/94.0.4606.61 Safari/537.36"
        }
        self.session.headers.update(headers)
        response = self.session.get(API_GET_BROWSER_DEVICE_ID)
        if response.status_code == 200:
            try:
                if response.text.find('callbackFunction') >= 0:
                    result = response.text[18:-2]
                    result = json.loads(result)
                    if not Config().is_cache_rail_id_enabled():
                       self.session.cookies.update({
                           'RAIL_EXPIRATION': result.get('exp'),
                           'RAIL_DEVICEID': result.get('dfp'),
                       })
                    else:
                       self.session.cookies.update({
                           'RAIL_EXPIRATION': Config().RAIL_EXPIRATION,
                           'RAIL_DEVICEID': Config().RAIL_DEVICEID,
                       })
            except:
                if retry_count < max_retries:
                    return self.request_device_id2(retry_count + 1)
        else:
            if retry_count < max_retries:
                return self.request_device_id2(retry_count + 1)

    @classmethod
    def wait_for_ready(cls):
        self = cls()
        if self.is_ready: return self
        stay_second(self.retry_time)
        return self.wait_for_ready()

    @classmethod
    def job_by_name(cls, name) -> Job:
        self = cls()
        for job in self.jobs:
            if job.job_name == name: return job
        return None

    @classmethod
    def job_by_name(cls, name) -> Job:
        self = cls()
        return objects_find_object_by_key_value(self.jobs, 'job_name', name)

    @classmethod
    def job_by_account_key(cls, account_key) -> Job:
        self = cls()
        return objects_find_object_by_key_value(self.jobs, 'account_key', account_key)

    @classmethod
    def get_query_api_type(cls):
        import re
        self = cls()
        if self.api_type:
            return self.api_type
        response = self.session.get(API_QUERY_INIT_PAGE)
        if response.status_code == 200:
            res = re.search(r'var CLeftTicketUrl = \'(.*)\';', response.text)
            try:
                self.api_type = res.group(1)
            except Exception:
                pass
        if not self.api_type:
            QueryLog.add_quick_log('查询地址获取失败, 正在重新获取...').flush()
            sleep(get_interval_num(self.interval))
        self.request_device_id(True)
        return cls.get_query_api_type()

# def get_jobs_from_cluster(self):
#     jobs = self.cluster.session.get_dict(Cluster.KEY_JOBS)
#     return jobs
#
# def update_jobs_of_cluster(self):
#     if config.CLUSTER_ENABLED and config.NODE_IS_MASTER:
#         return self.cluster.session.set_dict(Cluster.KEY_JOBS, self.query_jobs)
#
# def refresh_jobs(self):
#     if not config.CLUSTER_ENABLED: return
#     jobs = self.get_jobs_from_cluster()
#     if jobs != self.query_jobs:
#         self.jobs = []
#         self.query_jobs = jobs
#         QueryLog.add_quick_log(QueryLog.MESSAGE_JOBS_DID_CHANGED).flush()
#         self.init_jobs()
