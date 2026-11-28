# coding:utf-8
__author__ = "zkp"
# create by zkp on 2022/6/16
from urllib.parse import *

class Request(object):
    def __init__(self, raw:bytes):
        self.raw = raw
        self.method,self.path,self.headers,self.content,self.form,self.query,self.full_path = self._parse(raw)

    def _parse(self, raw:bytes):
        header,content = raw.split(b"\r\n\r\n",1)
        _, header = header.split(b"\r\n", 1)
        method,full_path = _.split()[:2]
        headers_dict = dict([[j.decode('utf-8') for j in i.split(b": ",1)] for i in  header.split(b"\r\n")])
        method = method.decode("utf-8")
        full_path = full_path.decode("utf-8")
        if '?' in full_path:
            path, query = full_path.split("?")[0],dict(parse_qsl(full_path.split("?")[1]))
        else:
            path,query = full_path,{}
        #print(method, path, headers_dict, content)
        #query = dict(parse_qsl(path.split("?")[1]))
        #query =
        if method == 'POST':
            form = {i.decode('utf-8'):j.decode("utf-8") for i,j in parse_qsl(content)}
        else:
            form = {}
        return method, path, headers_dict, content, form, query,full_path


