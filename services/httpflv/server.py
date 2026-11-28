# coding:utf-8
__author__ = "zkp"
# create by zkp on 2022/1/17
# http-rtp ----> httpflv
from gevent.monkey import patch_all;patch_all(thread=False,subprocess=False)
import gevent
from gevent.pool import Pool
import traceback
import psutil
from urllib import parse
import socket
import random
import os
import sys
import setproctitle
import hashlib, base64, struct, time
import datetime
import redis
from utils import process_task, request_utils, _av_multi
import re
#import urllib.parse
# encrypt 111



my_recv_stream_ip = ''


def print_to_logger(*args):
    now = datetime.datetime.now().isoformat(sep=' ', timespec='milliseconds')
    try:
        msg = " ".join([str(i) for i in args ])
        print(f"[{now}: INFO]:{msg}")
        #sys.stdout.flush()
    except Exception as e:
        print("logger err!!", str(e))
        pass
    sys.stdout.flush()


class Header(object):
    __slots__ = ('fin', 'mask', 'opcode', 'flags', 'length')

    FIN_MASK = 0x80
    OPCODE_MASK = 0x0f
    MASK_MASK = 0x80
    LENGTH_MASK = 0x7f

    RSV0_MASK = 0x40
    RSV1_MASK = 0x20
    RSV2_MASK = 0x10

    # bitwise mask that will determine the reserved bits for a frame header
    HEADER_FLAG_MASK = RSV0_MASK | RSV1_MASK | RSV2_MASK

    def __init__(self, fin=0, opcode=0, flags=0, length=0):
        self.mask = ''
        self.fin = fin
        self.opcode = opcode
        self.flags = flags
        self.length = length

    def mask_payload(self, payload):
        payload = bytearray(payload)
        mask = bytearray(self.mask)

        for i in range(self.length):
            payload[i] ^= mask[i % 4]

        return payload

    # it's the same operation
    unmask_payload = mask_payload

    def __repr__(self):
        opcodes = {
            0: 'continuation(0)',
            1: 'text(1)',
            2: 'binary(2)',
            8: 'close(8)',
            9: 'ping(9)',
            10: 'pong(10)'
        }
        flags = {
            0x40: 'RSV1 MASK',
            0x20: 'RSV2 MASK',
            0x10: 'RSV3 MASK'
        }

        return ("<Header fin={0} opcode={1} length={2} flags={3} mask={4} at "
                "0x{5:x}>").format(
                    self.fin,
                    opcodes.get(self.opcode, 'reserved({})'.format(self.opcode)),
                    self.length,
                    flags.get(self.flags, 'reserved({})'.format(self.flags)),
                    self.mask, id(self)
        )

    @classmethod
    def decode_header(cls, stream):
        """
        Decode a WebSocket header.

        :param stream: A file like object that can be 'read' from.
        :returns: A `Header` instance.
        """
        read = stream.read
        data = read(2)

        if len(data) != 2:
            raise Exception("Unexpected EOF while decoding header")

        first_byte, second_byte = struct.unpack('!BB', data)

        header = cls(
            fin=first_byte & cls.FIN_MASK == cls.FIN_MASK,
            opcode=first_byte & cls.OPCODE_MASK,
            flags=first_byte & cls.HEADER_FLAG_MASK,
            length=second_byte & cls.LENGTH_MASK)

        has_mask = second_byte & cls.MASK_MASK == cls.MASK_MASK

        if header.opcode > 0x07:
            if not header.fin:
                raise Exception(
                    "Received fragmented control frame: {0!r}".format(data))

            # Control frames MUST have a payload length of 125 bytes or less
            if header.length > 125:
                raise Exception(
                    "Control frame cannot be larger than 125 bytes: "
                    "{0!r}".format(data))

        if header.length == 126:
            # 16 bit length
            data = read(2)

            if len(data) != 2:
                raise Exception('Unexpected EOF while decoding header')

            header.length = struct.unpack('!H', data)[0]
        elif header.length == 127:
            # 64 bit length
            data = read(8)

            if len(data) != 8:
                raise Exception('Unexpected EOF while decoding header')

            header.length = struct.unpack('!Q', data)[0]

        if has_mask:
            mask = read(4)

            if len(mask) != 4:
                raise Exception('Unexpected EOF while decoding header')

            header.mask = mask

        return header

    @classmethod
    def encode_header(cls, fin, opcode, mask, length, flags):
        """
        Encodes a WebSocket header.

        :param fin: Whether this is the final frame for this opcode.
        :param opcode: The opcode of the payload, see `OPCODE_*`
        :param mask: Whether the payload is masked.
        :param length: The length of the frame.
        :param flags: The RSV* flags.
        :return: A bytestring encoded header.
        """
        first_byte = opcode
        second_byte = 0
        extra = b""
        result = bytearray()

        if fin:
            first_byte |= cls.FIN_MASK

        if flags & cls.RSV0_MASK:
            first_byte |= cls.RSV0_MASK

        if flags & cls.RSV1_MASK:
            first_byte |= cls.RSV1_MASK

        if flags & cls.RSV2_MASK:
            first_byte |= cls.RSV2_MASK

        # now deal with length complexities
        if length < 126:
            second_byte += length
        elif length <= 0xffff:
            second_byte += 126
            extra = struct.pack('!H', length)
        elif length <= 0xffffffffffffffff:
            second_byte += 127
            extra = struct.pack('!Q', length)
        else:
            raise Exception("too large frame")

        if mask:
            second_byte |= cls.MASK_MASK

        result.append(first_byte)
        result.append(second_byte)
        result.extend(extra)

        if mask:
            result.extend(mask)

        return result


def handle(sock, address):
    print_to_logger("connected", os.getpid(), sock, address, time.time())
    request_info = b''
    try:
        with gevent.Timeout(2):
            while 1:
                request_info += sock.recv(1024 * 1024)
                if b'\r\n\r\n' in request_info:
                    _ = re.search(br"[cC]ontent-[lL]ength: (\d+)", request_info)
                    # print("_", _)
                    if _:
                        length = int(_.groups()[0])
                        content = request_info.split(b'\r\n\r\n')[1]
                        if len(content) >= length:
                            break
                    else:
                        break
                gevent.sleep(0.01)
    except (Exception, BaseException) as e:
        print_to_logger("connection read header failed!!", sock, str(e), request_info)
    # print(sock, time.time(), "request_info", request_info)

    try:
        request = request_utils.Request(request_info)
    except Exception as e:
        print_to_logger("error! parse http request failed !", str(e))
        return

    if request.path in ("/", "/play.ts", '/play.flv', '/play.m2ts') or \
            re.match(r"/urlmode/(\d{2,20})/(\d{2,20})/(TCP-PASSIVE|UDP|TCP)\.(flv|ts|m2ts)",
                     request.path) or \
            re.match(r"/urlmode/(\d{2,20})/(\d{2,20})\.(flv|ts|m2ts)",
                     request.path):
        # 支持 flv  ts  m2ts

        if request.path in ("/", "/play.ts", '/play.flv', '/play.m2ts'):
            # 播放类型判断
            if request.path in ("/", "/play.flv"):
                play_type = 'flv'
            elif request.path == '/play.ts':
                play_type = 'ts'
            else:
                play_type = 'm2ts'

            # 兼容超算平台老的逻辑
            cam_url = request.query.get("cam_url", '').strip().removesuffix(".flv")
            # #######
            print_to_logger("cam_url", cam_url)
        else:
            _dev_id, _chan_id, rtp_mode, play_type = (
                re.match(r"/urlmode/(\d{2,20})/(\d{2,20})/?(TCP-PASSIVE|TCP|UDP|)\.(flv|ts|m2ts)",
                         request.path).groups())
            cam_url = f"gb28181://{_dev_id}/{_chan_id}"

        if 'allow_h265' in request.query:
            allow_h265 = True
        else:
            allow_h265 = False

        if 'allow_buff' in request.query:
            allow_buff = True
        else:
            allow_buff = False
        print_to_logger("request.query", request.query)

        if not cam_url:
            sock.sendall(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
            return

        content_type = b"video/x-flv" if play_type == 'flv' else b"video/mp2t"
        # not is_websocket:
        sock.send(b"HTTP/1.1 200 OK\r\n" +
                  b"Access-Control-Allow-Methods: GET, OPTIONS\r\n"+
                  b"Access-Control-Allow-Origin: *\r\n"+
                  b"Access-Control-Allow-Credentials: true\r\n" +
                  b"Content-Type: " + content_type + b"\r\n"+
                  b"\r\n")

        print_to_logger("send http header", time.time())

        redis_conn = redis.Redis.from_url(redis_url)
        queue_key = hashlib.md5(f"httpflv_queue_{cam_url}_{random.random()}".encode('utf-8')
                                ).hexdigest()[:10]
        if cam_url.startswith("gb28181://"):
            target_url = f"http://{forward_ip}:{forward_port}/gb28181/" + cam_url[10:] + "/"
        else:
            target_url = cam_url
        print_to_logger("target_url", target_url)
        md5_target_url = hashlib.md5(target_url.encode('utf-8')).hexdigest()[:10]
        sub_scribe_key = md5_target_url
        print_to_logger(target_url, "sub_scribe_key", sub_scribe_key,
                        'queue_key', queue_key)

        # 单个进程完成单个视频流的收流， ----> flv
        # 启动收流进程(此进程内部有自动处理逻辑，对单个视频流只会取一次流)
        print_to_logger("run_task", "av_recv_function")
        process_task.run_task(_av_multi.av_recv_function,
                            (cam_url, sub_scribe_key, redis_url, os.getpid(),
                             play_type, target_url, not allow_h265,
                             md5_target_url))

        # 启动mux进程
        if not allow_buff:
            # 不允许缓存
            task_id = process_task.run_task(_av_multi.av_mux_function,
                                            (cam_url, sub_scribe_key, redis_url, os.getpid(), play_type,
                                            target_url, queue_key))

        else:
            # 允许缓存
            task_id = process_task.run_task(_av_multi.av_mux_with_buff_function,
                                            (cam_url, sub_scribe_key, redis_url, os.getpid(), play_type,
                                             target_url, queue_key))

        last_data_time = time.time()
        print_to_logger("last_data_time", last_data_time)
        while 1:
            # 如果socket被关闭 或者 超过1.5分钟未获取到数据
            if time.time() - last_data_time > 10:
                print_to_logger("last data time > 10 s  end .....", last_data_time)
                break
            try:
                info = redis_conn.lpop(queue_key)
                assert len(info) > 0
                # gevent.sleep(0.001)
            except Exception as e:
                gevent.sleep(0.03)
            else:
                last_data_time = time.time()
                try:
                    sock.sendall(info)
                except Exception as e:
                    print_to_logger("sock.sendall error", str(e))
                    break
        print_to_logger("end.....")
        try:
            with open(f"/tmp/process_task/pids/{task_id}", "r") as f:
                worker_pid = int(f.read())
        except:
            print_to_logger("cant find pid!")
        else:
            try:
                p_obj = psutil.Process(pid=worker_pid)
                print_to_logger("rtp_mux process pid found", p_obj)
                p_obj.send_signal(9)
                p_obj.kill()
            except Exception as e:
                print_to_logger(str(e))
                pass
            try:
                p_obj.wait()
            except:
                pass
        redis_conn.delete(queue_key)
        redis_conn.close()



# 僵尸进程清理函数
def process_clean_fun():
    print_to_logger("process clean fun start ....", time.time())
    while 1:
        for child in psutil.Process(os.getpid()).children(recursive=True):
            try:
                if child.status() in (psutil.STATUS_ZOMBIE, psutil.STATUS_DEAD):
                    child.send_signal(9)
                    child.kill()
                    child.wait()
            except Exception as e:
                print_to_logger("process clean fun error", str(e))
        gevent.sleep(1)


if __name__ == '__main__':
    # 配置文件解析

    httpflv_port = os.environ.get('HTTPFLV_PORT', None) or 8008
    forward_ip = os.environ.get('FORWARD_IP', '127.0.0.1')  # '127.0.0.1'
    forward_port = int(os.environ.get('FORWARD_PORT', '8019'))
    redis_url = os.environ.get("REDIS_URL", 'redis://127.0.0.1:6379/8')

    # 进程title设置
    setproctitle.setproctitle("gbs_flv_server")
    pool = Pool(1000)
    from gevent.server import StreamServer
    server = StreamServer(('', int(httpflv_port)), handle, spawn=pool)
    server.start()
    server.socket.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024*1024*32)
    try:
        redis_con = redis.Redis.from_url(redis_url) # .ping()
        assert redis_con.ping() == True
    except:
        raise Exception("redis 无法连接！" + redis_url)
    print(f'httpflv_server start {httpflv_port}..', time.time())
    print("redis_url", redis_url)
    print("forward_ip", forward_ip)
    greenlet_1 = gevent.spawn(process_clean_fun)
    server.start()
    # fork n次， 产生n个子进程。 一共n+1个进程。
    for i in range(3):
        res = os.fork()
        if res == 0:
            break
    while True:
        gevent.sleep(1)
