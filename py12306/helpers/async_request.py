# -*- coding: utf-8 -*-
"""
异步请求处理模块
使用 asyncio + aiohttp 替代 threading + requests
提供高性能的并发查询能力
"""

import asyncio
import aiohttp
import time
from typing import Dict, Any, Optional, Coroutine


class AsyncRequest:
    """
    异步请求处理器
    使用 aiohttp 实现高并发 HTTP 请求
    """

    def __init__(self, timeout=5, max_concurrent=50):
        """
        :param timeout: 请求超时时间（秒）
        :param max_concurrent: 最大并发数
        """
        self.timeout = timeout
        self.max_concurrent = max_concurrent
        self.semaphore = None  # 并发信号量
        self.session = None    # aiohttp session
        self.connector = None  # aiohttp connector

    async def __aenter__(self):
        """上下文管理器入口"""
        await self.init_session()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器出口"""
        await self.close_session()

    async def init_session(self):
        """初始化 aiohttp session"""
        # 创建连接器，限制连接池大小
        self.connector = aiohttp.TCPConnector(
            limit=self.max_concurrent,  # 连接池大小
            limit_per_host=20,          # 每个主机的连接数
            ttl_dns_cache=300,          # DNS 缓存时间
            ssl=False,                  # 禁用 SSL 验证（12306 证书问题）
        )

        # 创建 session
        self.session = aiohttp.ClientSession(
            connector=self.connector,
            timeout=aiohttp.ClientTimeout(total=self.timeout)
        )

        # 创建并发信号量
        self.semaphore = asyncio.Semaphore(self.max_concurrent)

    async def close_session(self):
        """关闭 session"""
        if self.session:
            await self.session.close()
        if self.connector:
            await self.connector.close()

    async def get(self, url: str, **kwargs) -> 'AsyncResponse':
        """
        异步 GET 请求
        :param url: 请求URL
        :param kwargs: 其他参数
        :return: AsyncResponse 对象
        """
        return await self.request('GET', url, **kwargs)

    async def post(self, url: str, **kwargs) -> 'AsyncResponse':
        """
        异步 POST 请求
        :param url: 请求URL
        :param kwargs: 其他参数
        :return: AsyncResponse 对象
        """
        return await self.request('POST', url, **kwargs)

    async def request(self, method: str, url: str, **kwargs) -> 'AsyncResponse':
        """
        异步请求（带并发控制）
        :param method: 请求方法
        :param url: 请求URL
        :param kwargs: 其他参数
        :return: AsyncResponse 对象
        """
        # 使用信号量限制并发
        async with self.semaphore:
            start_time = time.time()

            try:
                # 自动添加随机请求头
                from py12306.helpers.optimize import HeaderGenerator
                if 'headers' not in kwargs or not kwargs['headers']:
                    kwargs['headers'] = HeaderGenerator.generate_headers()

                # 发送请求
                response = await self.session.request(method, url, **kwargs)
                elapsed = time.time() - start_time

                return AsyncResponse(response, elapsed)

            except asyncio.TimeoutError:
                elapsed = time.time() - start_time
                return AsyncResponse(None, elapsed, status_code=408, reason='Request Timeout')
            except Exception as e:
                elapsed = time.time() - start_time
                return AsyncResponse(None, elapsed, status_code=500, reason=str(e))

    async def cdn_request(self, url: str, cdn_url: str, **kwargs) -> 'AsyncResponse':
        """
        CDN 请求
        :param url: 原始URL
        :param cdn_url: CDN URL
        :param kwargs: 其他参数
        :return: AsyncResponse 对象
        """
        # 使用 CDN URL，但保留原始 Host 头
        if 'headers' not in kwargs:
            kwargs['headers'] = {}
        kwargs['headers']['Host'] = self._extract_host(url)

        return await self.request('GET', cdn_url, **kwargs)

    @staticmethod
    def _extract_host(url: str) -> str:
        """从URL提取Host"""
        from urllib.parse import urlparse
        parsed = urlparse(url)
        return parsed.netloc

    async def batch_get(self, urls: list) -> list:
        """
        批量并发 GET 请求
        :param urls: URL列表
        :return: 响应列表
        """
        tasks = [self.get(url) for url in urls]
        return await asyncio.gather(*tasks, return_exceptions=True)


class AsyncResponse:
    """
    异步响应包装类
    模拟 requests.Response 接口，保持代码兼容性
    """

    def __init__(self, response: Optional[aiohttp.ClientResponse], elapsed: float,
                 status_code: int = None, reason: str = None):
        """
        :param response: aiohttp 响应对象
        :param elapsed: 请求耗时
        :param status_code: 状态码（用于错误响应）
        :param reason: 原因（用于错误响应）
        """
        self._response = response
        self.elapsed = type('obj', (object,), {'total_seconds': lambda: elapsed})()
        self.status_code = status_code if status_code is not None else (response.status if response else 500)
        self.reason = reason if reason is not None else (response.reason if response else 'Unknown Error')
        self._text = None
        self._json = None

    @property
    def text(self) -> str:
        """响应文本"""
        if self._text is None and self._response:
            # 注意：这里需要同步获取，实际使用时需要注意
            import asyncio
            try:
                loop = asyncio.get_event_loop()
                if loop.is_running():
                    # 如果在运行中的事件循环，使用 create_task
                    import warnings
                    warnings.warn("在异步上下文中调用 .text 属性可能导致问题")
                self._text = asyncio.get_event_loop().run_until_complete(self._response.text())
            except:
                self._text = ""
        return self._text or ""

    async def text_async(self) -> str:
        """异步获取响应文本"""
        if self._response:
            self._text = await self._response.text()
        return self._text or ""

    async def json_async(self, default=None) -> Dict[str, Any]:
        """异步解析 JSON"""
        if self._response:
            try:
                self._json = await self._response.json()
            except:
                return default if default is not None else {}
        return self._json if self._json else (default if default is not None else {})

    def json(self, default=None) -> Dict[str, Any]:
        """同步解析 JSON（兼容性接口）"""
        if self._json is not None:
            return self._json

        import json
        text = self.text
        try:
            self._json = json.loads(text)
        except:
            return default if default is not None else {}

        return self._json if self._json is not None else (default if default is not None else {})

    async def close(self):
        """关闭响应"""
        if self._response:
            self._response.close()


class AsyncRequestPool:
    """
    异步请求池管理器
    管理多个异步请求实例，支持动态调整并发数
    """

    _instance = None
    _pool = {}

    @classmethod
    def get_instance(cls, max_concurrent=50, timeout=5) -> AsyncRequest:
        """获取或创建异步请求实例"""
        key = f"{max_concurrent}_{timeout}"

        if key not in cls._pool:
            # 创建新实例
            instance = AsyncRequest(max_concurrent=max_concurrent, timeout=timeout)
            cls._pool[key] = instance

        return cls._pool[key]

    @classmethod
    async def close_all(cls):
        """关闭所有实例"""
        for instance in cls._pool.values():
            await instance.close_session()
        cls._pool.clear()


class ConcurrencyController:
    """
    并发控制器
    使用 asyncio.Semaphore 控制并发数量
    """

    def __init__(self, max_concurrent=50):
        """
        :param max_concurrent: 最大并发数
        """
        self.max_concurrent = max_concurrent
        self.semaphore = asyncio.Semaphore(max_concurrent)
        self.active_tasks = 0
        self.total_requests = 0

    async def acquire(self):
        """获取并发许可"""
        await self.semaphore.acquire()
        self.active_tasks += 1
        self.total_requests += 1

    def release(self):
        """释放并发许可"""
        self.active_tasks -= 1
        self.semaphore.release()

    async def execute_with_limit(self, coro: Coroutine) -> Any:
        """
        在并发限制下执行协程
        :param coro: 要执行的协程
        :return: 协程执行结果
        """
        await self.acquire()
        try:
            result = await coro
            return result
        finally:
            self.release()

    def get_stats(self) -> Dict[str, int]:
        """获取统计信息"""
        return {
            'active_tasks': self.active_tasks,
            'total_requests': self.total_requests,
            'max_concurrent': self.max_concurrent,
        }


async def batch_query_with_limit(controller: ConcurrencyController, urls: list) -> list:
    """
    批量查询（带并发限制）
    :param controller: 并发控制器
    :param urls: URL列表
    :return: 响应列表
    """
    async def fetch_one(url):
        return await controller.execute_with_limit(fetch_single_url(url))

    async def fetch_single_url(url):
        # 这里使用 AsyncRequest 实例
        async with AsyncRequest(max_concurrent=controller.max_concurrent) as request:
            return await request.get(url)

    tasks = [fetch_one(url) for url in urls]
    return await asyncio.gather(*tasks, return_exceptions=True)


# 便捷函数
async def async_get(url: str, **kwargs) -> AsyncResponse:
    """便捷的异步 GET 请求"""
    async with AsyncRequest() as request:
        return await request.get(url, **kwargs)


async def async_post(url: str, **kwargs) -> AsyncResponse:
    """便捷的异步 POST 请求"""
    async with AsyncRequest() as request:
        return await request.post(url, **kwargs)
