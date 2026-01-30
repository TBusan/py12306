# -*- coding: utf-8 -*-
"""
多进程架构模块
将查询、验证码识别、订单处理分离到不同进程
避免 CPU 密集型任务阻塞查询
"""

import multiprocessing as mp
import multiprocessing.queues as mp_queues
from multiprocessing import Process, Queue, Pipe, Manager
import os
import time


class ProcessType:
    """进程类型枚举"""
    QUERY = 'query'          # 查询进程
    CAPTCHA = 'captcha'      # 验证码识别进程
    ORDER = 'order'          # 订单处理进程
    MONITOR = 'monitor'      # 监控进程


class ProcessManager:
    """
    多进程管理器
    管理查询、验证码、订单等各类进程
    """

    def __init__(self):
        self.processes = {}
        self.task_queues = {}
        self.result_queues = {}
        self.manager = Manager()
        self.shared_dict = self.manager.dict()
        self.is_running = False

        # 配置
        from py12306.config import Config
        config = Config()

        self.query_process_count = config.QUERY_PROCESS_COUNT if hasattr(config, 'QUERY_PROCESS_COUNT') else 2
        self.captcha_process_count = config.CAPTCHA_PROCESS_COUNT if hasattr(config, 'CAPTCHA_PROCESS_COUNT') else 1
        self.order_process_count = config.ORDER_PROCESS_COUNT if hasattr(config, 'ORDER_PROCESS_COUNT') else 1

    def start_all(self):
        """启动所有进程"""
        if self.is_running:
            return

        self.is_running = True
        QueryLog.add_quick_log('=== 启动多进程架构 ===').flush()

        # 启动查询进程
        for i in range(self.query_process_count):
            self._start_query_process(i)

        # 启动验证码进程
        for i in range(self.captcha_process_count):
            self._start_captcha_process(i)

        # 启动订单进程
        for i in range(self.order_process_count):
            self._start_order_process(i)

        QueryLog.add_quick_log(
            f'多进程已启动: 查询进程x{self.query_process_count}, '
            f'验证码进程x{self.captcha_process_count}, 订单进程x{self.order_process_count}'
        ).flush()

    def _start_query_process(self, index):
        """启动查询进程"""
        task_queue = Queue(maxsize=100)
        result_queue = Queue(maxsize=100)

        process = QueryProcess(
            process_id=f'query_{index}',
            task_queue=task_queue,
            result_queue=result_queue,
            shared_dict=self.shared_dict
        )

        process.start()
        self.processes[f'query_{index}'] = process
        self.task_queues[f'query_{index}'] = task_queue
        self.result_queues[f'query_{index}'] = result_queue

    def _start_captcha_process(self, index):
        """启动验证码识别进程"""
        task_queue = Queue(maxsize=50)
        result_queue = Queue(maxsize=50)

        process = CaptchaProcess(
            process_id=f'captcha_{index}',
            task_queue=task_queue,
            result_queue=result_queue,
            shared_dict=self.shared_dict
        )

        process.start()
        self.processes[f'captcha_{index}'] = process
        self.task_queues[f'captcha_{index}'] = task_queue
        self.result_queues[f'captcha_{index}'] = result_queue

    def _start_order_process(self, index):
        """启动订单处理进程"""
        task_queue = Queue(maxsize=50)
        result_queue = Queue(maxsize=50)

        process = OrderProcess(
            process_id=f'order_{index}',
            task_queue=task_queue,
            result_queue=result_queue,
            shared_dict=self.shared_dict
        )

        process.start()
        self.processes[f'order_{index}'] = process
        self.task_queues[f'order_{index}'] = task_queue
        self.result_queues[f'order_{index}'] = result_queue

    def submit_query_task(self, task_data):
        """提交查询任务到空闲的查询进程"""
        # 简单的轮询策略
        for process_id in self.task_queues:
            if process_id.startswith('query_'):
                try:
                    self.task_queues[process_id].put_nowait(task_data)
                    return True
                except:
                    continue
        return False

    def submit_captcha_task(self, task_data):
        """提交验证码任务"""
        for process_id in self.task_queues:
            if process_id.startswith('captcha_'):
                try:
                    self.task_queues[process_id].put_nowait(task_data)
                    return True
                except:
                    continue
        return False

    def submit_order_task(self, task_data):
        """提交订单任务"""
        for process_id in self.task_queues:
            if process_id.startswith('order_'):
                try:
                    self.task_queues[process_id].put_nowait(task_data)
                    return True
                except:
                    continue
        return False

    def stop_all(self):
        """停止所有进程"""
        self.is_running = False

        for process_id, process in self.processes.items():
            if process.is_alive():
                process.terminate()
                process.join(timeout=5)

        self.processes.clear()
        self.task_queues.clear()
        self.result_queues.clear()

        QueryLog.add_quick_log('=== 所有进程已停止 ===').flush()

    def get_stats(self):
        """获取进程统计信息"""
        stats = {
            'total_processes': len(self.processes),
            'query_processes': self.query_process_count,
            'captcha_processes': self.captcha_process_count,
            'order_processes': self.order_process_count,
            'is_running': self.is_running,
        }

        # 获取各进程的状态
        for process_id, process in self.processes.items():
            if process.is_alive():
                stats[f'{process_id}_status'] = 'running'
            else:
                stats[f'{process_id}_status'] = 'stopped'

        return stats


class BaseWorkerProcess(Process):
    """工作进程基类"""

    def __init__(self, process_id, task_queue, result_queue, shared_dict):
        super().__init__()
        self.process_id = process_id
        self.task_queue = task_queue
        self.result_queue = result_queue
        self.shared_dict = shared_dict
        self.is_running = False

    def run(self):
        """进程主循环"""
        self.is_running = True
        self.initialize()

        while self.is_running:
            try:
                # 从队列获取任务（带超时）
                task = self.task_queue.get(timeout=1)

                # 处理任务
                result = self.process_task(task)

                # 返回结果
                if result is not None:
                    self.result_queue.put(result)

            except:
                # 队列为空，继续循环
                continue

        self.cleanup()

    def initialize(self):
        """初始化（子类实现）"""
        pass

    def process_task(self, task):
        """处理任务（子类实现）"""
        return None

    def cleanup(self):
        """清理资源（子类实现）"""
        pass

    def stop(self):
        """停止进程"""
        self.is_running = False


class QueryProcess(BaseWorkerProcess):
    """
    查询进程
    专门处理余票查询请求
    """

    def initialize(self):
        """初始化查询进程"""
        from py12306.log.query_log import QueryLog
        QueryLog.add_quick_log(f'[查询进程 {self.process_id}] 已启动').flush()

        # 初始化异步查询环境
        self.init_async_query()

    def init_async_query(self):
        """初始化异步查询"""
        # 这里可以初始化异步请求池
        pass

    def process_task(self, task):
        """处理查询任务"""
        try:
            # task 格式: {'type': 'query', 'url': '...', 'params': {...}}
            if task.get('type') == 'query':
                # 执行查询
                url = task.get('url')
                params = task.get('params', {})

                # 使用异步请求执行查询
                import asyncio
                from py12306.helpers.async_request import AsyncRequest

                async def do_query():
                    async with AsyncRequest() as request:
                        return await request.get(url, **params)

                # 在新的事件循环中执行
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                try:
                    result = loop.run_until_complete(do_query())

                    return {
                        'type': 'query_result',
                        'success': result.status_code == 200,
                        'data': result.json(),
                        'status_code': result.status_code,
                    }
                finally:
                    loop.close()

        except Exception as e:
            return {
                'type': 'error',
                'error': str(e)
            }

    def cleanup(self):
        """清理资源"""
        from py12306.log.query_log import QueryLog
        QueryLog.add_quick_log(f'[查询进程 {self.process_id}] 已停止').flush()


class CaptchaProcess(BaseWorkerProcess):
    """
    验证码识别进程
    专门处理滑块验证码等识别任务
    """

    def initialize(self):
        """初始化验证码进程"""
        from py12306.log.query_log import QueryLog
        QueryLog.add_quick_log(f'[验证码进程 {self.process_id}] 已启动').flush()

    def process_task(self, task):
        """处理验证码识别任务"""
        try:
            # task 格式: {'type': 'captcha', 'html': '...', 'image': '...'}
            if task.get('type') == 'captcha':
                # 调用浏览器进行验证码识别
                result = self.solve_captcha(task)

                return {
                    'type': 'captcha_result',
                    'success': result.get('success', False),
                    'data': result,
                }

        except Exception as e:
            return {
                'type': 'error',
                'error': str(e)
            }

    def solve_captcha(self, task):
        """解决验证码"""
        # 这里可以调用浏览器或其他验证码识别服务
        from py12306.helpers.browser import Browser

        try:
            browser = Browser()
            result = browser.request_init_slide(None, task.get('html', ''))
            return {'success': True, 'result': result}
        except Exception as e:
            return {'success': False, 'error': str(e)}

    def cleanup(self):
        """清理资源"""
        from py12306.log.query_log import QueryLog
        QueryLog.add_quick_log(f'[验证码进程 {self.process_id}] 已停止').flush()


class OrderProcess(BaseWorkerProcess):
    """
    订单处理进程
    专门处理订单提交任务
    """

    def initialize(self):
        """初始化订单进程"""
        from py12306.log.query_log import QueryLog
        QueryLog.add_quick_log(f'[订单进程 {self.process_id}] 已启动').flush()

    def process_task(self, task):
        """处理订单任务"""
        try:
            # task 格式: {'type': 'order', 'user': ..., 'ticket_info': ...}
            if task.get('type') == 'order':
                # 执行订单提交
                result = self.submit_order(task)

                return {
                    'type': 'order_result',
                    'success': result.get('success', False),
                    'data': result,
                }

        except Exception as e:
            return {
                'type': 'error',
                'error': str(e)
            }

    def submit_order(self, task):
        """提交订单"""
        # 这里调用订单处理逻辑
        from py12306.order.order import Order
        from py12306.user.user import User

        try:
            user = User.get_user(task.get('account_key'))
            if not user:
                return {'success': False, 'error': 'User not found'}

            order = Order(user=user, query=task.get('query'))
            result = order.order()

            return {'success': True, 'result': result}
        except Exception as e:
            return {'success': False, 'error': str(e)}

    def cleanup(self):
        """清理资源"""
        from py12306.log.query_log import QueryLog
        QueryLog.add_quick_log(f'[订单进程 {self.process_id}] 已停止').flush()


# 全局进程管理器实例
_process_manager = None


def get_process_manager():
    """获取进程管理器单例"""
    global _process_manager
    if _process_manager is None:
        _process_manager = ProcessManager()
    return _process_manager


def start_multi_process():
    """启动多进程架构"""
    from py12306.config import Config
    if not hasattr(Config(), 'MULTI_PROCESS_ENABLED') or not Config().MULTI_PROCESS_ENABLED:
        return False

    manager = get_process_manager()
    manager.start_all()
    return True


def stop_multi_process():
    """停止多进程架构"""
    global _process_manager
    if _process_manager:
        _process_manager.stop_all()
        _process_manager = None


# 导入 QueryLog
from py12306.log.query_log import QueryLog
