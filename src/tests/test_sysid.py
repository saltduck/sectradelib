# coding:utf8
from datetime import datetime

from nose.tools import eq_, with_setup

from ..models import Instrument, Account, Order
from .utils import TestTrader

def setup_func():
    Instrument.objects.create(secid='XX1505', name='XX1505', symbol='XX1505', quoted_currency='CNY', multiplier=1.0)

def teardown_func():
    Instrument.objects.filter(secid='XX1505').first().delete()
    a = Account.objects.filter(code='test').first()
    for o in a.orders:
        o.delete()
    a.delete()

@with_setup(setup_func, teardown_func)
def test_update_sys_id_on_stale_instance():
    trader = TestTrader('test', 'test', 'CNY', 'XX1505')
    inst = Instrument.objects.filter(secid='XX1505').first()
    # open_order 返回的实例缓存的 sys_id 一直是 ''
    order = trader.open_order(inst, 0.0, 1, True)
    trader.on_new_order(order.local_id, 'XX1505', 'ORDER1', True, 0.0, 1, datetime.now())

    order.update_sys_id('ORDER2')
    eq_(Order.objects.filter(sys_id='ORDER2').first(), order)
    eq_(len(Order.objects.filter(sys_id='ORDER1')), 0)

@with_setup(setup_func, teardown_func)
def test_new_order_after_sys_id_preset():
    trader = TestTrader('test', 'test', 'CNY', 'XX1505')
    inst = Instrument.objects.filter(secid='XX1505').first()
    order = trader.open_order(inst, 0.0, 1, True)
    order.update_sys_id('ORDER1')

    trader.on_new_order(order.local_id, 'XX1505', 'ORDER1', True, 0.0, 1, datetime.now())
    order = Order.objects.get_by_id(order.id)
    eq_(order.status, Order.OS_NEW)
    eq_(order.is_long, True)

@with_setup(setup_func, teardown_func)
def test_new_order_with_empty_sys_id_is_ignored():
    trader = TestTrader('test', 'test', 'CNY', 'XX1505')
    inst = Instrument.objects.filter(secid='XX1505').first()
    order = trader.open_order(inst, 0.0, 1, True)

    trader.on_new_order(order.local_id, 'XX1505', '', True, 0.0, 1, datetime.now())
    order = Order.objects.get_by_id(order.id)
    eq_(order.status, Order.OS_NONE)

@with_setup(setup_func, teardown_func)
def test_replayed_new_order_with_old_sys_id():
    trader = TestTrader('test', 'test', 'CNY', 'XX1505')
    inst = Instrument.objects.filter(secid='XX1505').first()
    order = trader.open_order(inst, 0.0, 1, True)
    trader.on_new_order(order.local_id, 'XX1505', 'ORDER1', True, 0.0, 1, datetime.now())
    trader.on_trade('EXEC1', 'XX1505', 'ORDER1', 5000, 1, datetime.now())
    order = Order.objects.get_by_id(order.id)
    order.update_sys_id('ORDER2')

    # 重发的下单确认仍带旧单号
    trader.on_new_order(order.local_id, 'XX1505', 'ORDER1', True, 0.0, 1, datetime.now())
    order = Order.objects.get_by_id(order.id)
    eq_(order.sys_id, 'ORDER2')
    eq_(order.status, Order.OS_FILLED)

@with_setup(setup_func, teardown_func)
def test_history_trade_with_old_sys_id():
    trader = TestTrader('test', 'test', 'CNY', 'XX1505')
    inst = Instrument.objects.filter(secid='XX1505').first()
    order = trader.open_order(inst, 0.0, 1, True)
    trader.on_new_order(order.local_id, 'XX1505', 'ORDER1', True, 0.0, 1, datetime.now())
    order = Order.objects.get_by_id(order.id)
    order.update_sys_id('ORDER2')

    trader.on_history_trade('EXEC1', 'XX1505', 'ORDER1', order.local_id, True, 5000, 1, datetime.now())
    order = Order.objects.get_by_id(order.id)
    eq_(order.status, Order.OS_FILLED)
    eq_(order.filled_volume, 1)
