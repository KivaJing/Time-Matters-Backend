import unittest
from unittest.mock import patch
from types import SimpleNamespace
import revision_broker_readback as b

class FakeMessage:
    def __init__(self,topic,offset,value):self.t=topic;self.o=offset;self.v=value
    def topic(self):return self.t
    def partition(self):return 0
    def offset(self):return self.o
    def value(self):return self.v
    def key(self):return b'key'
    def error(self):return None

class FakeReader:
    def __init__(self,rows,bounds=None):self.rows=rows;self.bounds=bounds or (0,len(rows));self.calls=[];self.once=False
    def get_watermark_offsets(self,tp,**kwargs):
        self.calls.append(tp.topic)
        if self.once:self.once=False;raise KeyError(tp.topic)
        return self.bounds
    def assign(self,tps):self.it=iter(self.rows)
    def poll(self,timeout):return next(self.it,None)
    def unassign(self):pass

class TestReadback(unittest.TestCase):
    name='rev_0123456789ab_raw'
    def setUp(self):
        self.mock=patch.object(b,'topic_partition',side_effect=lambda n,o=None:SimpleNamespace(topic=n,offset=o));self.mock.start();self.addCleanup(self.mock.stop)
    def read(self,c):return b.read_exact(c,self.name,[{'offset':0,'value':1}],parse=lambda k,v:int(v))
    def test_exact(self):self.assertEqual(self.read(FakeReader([FakeMessage(self.name,0,b'1')])),1)
    def test_value_mismatch(self):
        with self.assertRaises(ValueError):self.read(FakeReader([FakeMessage(self.name,0,b'2')]))
    def test_gap(self):
        with self.assertRaises(ValueError):self.read(FakeReader([FakeMessage(self.name,1,b'1')]))
    def test_bounds(self):
        with self.assertRaises(ValueError):self.read(FakeReader([],bounds=(1,1)))
    def test_retry_and_independent_partitions(self):
        c=FakeReader([]);c.once=True
        self.assertEqual(b.broker_bounds(c,[self.name,self.name.replace('raw','changes')]),{self.name:(0,0),self.name.replace('raw','changes'):(0,0)})
        self.assertEqual(c.calls,[self.name,self.name,self.name.replace('raw','changes')])

if __name__=='__main__':unittest.main(verbosity=2)
