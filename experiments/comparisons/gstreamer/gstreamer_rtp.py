"""Linux GStreamer RTP sender and synchronized application callback capture."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import csv
import os
from pathlib import Path
import socket
import struct
import sys
import threading
import time

from pico_disco_worker import acknowledgement, command, emit, experiment_routes
from pico_report_transfer import send_file
from router import calibrate
from disco_udp import DATA, offer_offsets

ID = struct.Struct('!IIQ')
RATE = 90_000
PAYLOAD_SIZE = DATA.size + 64


def sleep_until(ns):
    remaining = (ns-time.monotonic_ns())/1e9
    if remaining > 0:
        time.sleep(remaining)


def gst_runtime(host):
    import gi
    gi.require_version('Gst', '1.0')
    gi.require_version('GstNet', '1.0')
    from gi.repository import Gst, GstNet
    Gst.init(None)
    clock = GstNet.NtpClock.new('reference', host, 123, 0)
    if not clock.wait_for_sync(30*Gst.SECOND):
        raise RuntimeError(f'GStreamer could not synchronize to NTP server {host}')
    return Gst,clock


def start_pipeline(stack, gst, pipeline, clock):
    pipeline.use_clock(clock)
    stack.callback(pipeline.set_state, gst.State.NULL)
    if pipeline.set_state(gst.State.PLAYING) == gst.StateChangeReturn.FAILURE:
        check_bus(gst,pipeline)
        raise RuntimeError('Could not start RTP pipeline')
    result, state, _ = pipeline.get_state(5*gst.SECOND)
    if result == gst.StateChangeReturn.FAILURE or state != gst.State.PLAYING:
        check_bus(gst,pipeline)
        raise RuntimeError(f'Pipeline did not enter PLAYING: {state}')


def check_bus(gst,pipeline):
    msg = pipeline.get_bus().pop_filtered(gst.MessageType.ERROR)
    if msg:
        error, debug = msg.parse_error()
        raise RuntimeError(f'{msg.src.get_name()}: {error.message} ({debug})')


def receiver(cfg, gst, clock, stack):
    role = cfg['role']
    idx = cfg['roles'].index(role)
    path = cfg['branches'][role]
    experiment_routes(stack,path['sink_ip'],path['router_ip'],[cfg['source']])
    pipe = gst.parse_launch('udpsrc name=input port=0 ! rtpjitterbuffer name=jb rfc7273-sync=true '
                            '! rtpgstdepay ! fakesink name=app signal-handoffs=true sync=true async=false')
    udp, jb, app = [pipe.get_by_name(name) for name in ('input','jb','app')]
    udp.set_property('address',path['sink_ip'])
    caps = gst.Caps.from_string('application/x-rtp,media=application,encoding-name=X-GST,'
                                'clock-rate=90000,payload=96')
    caps.set_value('a-ts-refclk','ntp='+cfg['ntp_host'])
    caps.set_value('a-mediaclk','direct=0')
    udp.set_property('caps',caps)
    if cfg['latency_ms'] is not None:
        jb.set_property('latency',cfg['latency_ms'])
    stream = stack.enter_context(open('client.csv','w',newline=''))
    writer = csv.writer(stream)
    writer.writerow(('coflow_id','message_id','receiver','packet_index','app_access_mono_ns','target_sink_ns',
                     'source_reference_ns','playout_pts_reference_ns','callback_reference_ns'))
    errors = []
    def handoff(sink, buf, pad):
        stamp = time.monotonic_ns()
        try:
            reference = clock.get_time()
            flow, msg, created = ID.unpack(buf.extract_dup(0, ID.size))
            if flow != cfg['coflow']:
                return
            event = pad.get_sticky_event(gst.EventType.SEGMENT,0)
            running = event.parse_segment().to_running_time(gst.Format.TIME,buf.pts)
            if running == gst.CLOCK_TIME_NONE:
                raise ValueError('Missing scheduled playout timestamp')
            writer.writerow((flow,msg,idx,0,stamp,0,created,pipe.get_base_time()+running,reference))
        except Exception as exc:
            errors.append(str(exc))
    app.connect('handoff',handoff)
    control = stack.enter_context(socket.socket(socket.AF_INET,socket.SOCK_DGRAM))
    control.bind((os.environ['SSH_CONNECTION'].split()[2],0))
    start_pipeline(stack,gst,pipe,clock)
    emit('listening',port=udp.get_property('port'),clock_peer=control.getsockname(),
         latency_ms=jb.get_property('latency'),processing_deadline_ns=app.get_property('processing-deadline'),
         version=gst.version_string())
    acknowledgement('finish',1800,control,dict(cfg,source=socket.gethostbyname(cfg['nodes']['source'][0])))
    check_bus(gst,pipe)
    pipe.set_state(gst.State.NULL)
    stream.flush()
    if errors or not clock.is_synced():
        raise RuntimeError(f'Callback capture or reference clock error: {errors[:2]}')
    emit('capture')
    send_file(Path('client.csv'),sys.stdout)


def sender(cfg,gst,clock,stack):
    from pico_path_steps import run_schedule
    roles = cfg['roles']
    ips = [cfg['branches'][r]['sink_ip'] for r in roles]
    dev = experiment_routes(stack,cfg['source'],cfg['gateway'],ips)
    before = command('tc','qdisc','show','dev',dev)
    if not any(' 0: root' in line for line in before.splitlines()):
        raise RuntimeError(f'Unexpected configured qdisc on {dev}: {before}')
    command('tc','qdisc','add','dev',dev,'root','fq')
    stack.callback(command,'tc','qdisc','del','dev',dev,'root')
    pipe = gst.parse_launch('appsrc name=updates is-live=true format=time caps=application/octet-stream '
                            '! rtpgstpay name=pay pt=96 config-interval=1 '
                            '! multiudpsink name=out sync=false async=false')
    epoch = (clock.get_time()//gst.SECOND-1)*gst.SECOND
    # The wire timestamp equals the NTP reference clock scaled to 90 kHz, modulo 2^32.
    # Give appsrc running-time PTS and signal the corresponding direct=0 clock at the receiver.
    pipe.set_start_time(gst.CLOCK_TIME_NONE)
    pipe.set_base_time(epoch)
    pipe.get_by_name('pay').set_property('timestamp-offset',(epoch//gst.SECOND*RATE)&0xffffffff)
    udp = pipe.get_by_name('out')
    udp.set_property('bind-address',cfg['source'])
    udp.set_property('clients',','.join(f"{ip}:{cfg['endpoints'][r]['port']}" for r,ip in zip(roles,ips)))
    start_pipeline(stack,gst,pipe,clock)
    src = pipe.get_by_name('updates')
    clocks = []
    token = bytes.fromhex(cfg['session'])
    stop = threading.Event()
    def observe():
        with ThreadPoolExecutor(max_workers=len(roles)) as pool:
            while True:
                tasks = {r:pool.submit(calibrate,token,cfg['endpoints'][r]['clock_peer'],required=False)
                         for r in roles}
                clocks.append({r:t.result()[0] for r,t in tasks.items()})
                if stop.wait(.2):
                    break
    def push(msg):
        created = time.monotonic_ns()
        reference = clock.get_time()
        data = ID.pack(cfg['coflow'],msg,reference).ljust(PAYLOAD_SIZE,b'\0')
        buf = gst.Buffer.new_wrapped(data)
        buf.pts = reference - epoch
        if src.emit('push-buffer',buf) != gst.FlowReturn.OK:
            raise RuntimeError('GStreamer rejected an offered update')
        return created
    with ThreadPoolExecutor(max_workers=2) as threads:
        observation = threads.submit(observe)
        try:
            emit('ready')
            acknowledgement('go',600)
            start = time.monotonic_ns()
            for msg, offset in offer_offsets(cfg['warmup'],40_000_000,cfg['app_seed']+1000000):
                sleep_until(start+offset)
                push(cfg['static_updates']+msg)
            schedule = threads.submit(run_schedule,cfg,stop) if cfg.get('step_count') else None
            with open('manifest.csv','w',newline='') as f:
                writer = csv.writer(f)
                writer.writerow(('coflow_id','message_id','receiver','created_mono_ns','release_source_ns','app_due_offset_ns'))
                start = time.monotonic_ns()
                for msg, offset in offer_offsets(cfg['static_updates'],40_000_000,cfg['app_seed']):
                    sleep_until(start+offset)
                    writer.writerow((cfg['coflow'],msg,0,push(msg),0,offset))
            time.sleep(1+max(e['latency_ms'] for e in cfg['endpoints'].values())/1000)
            steps = schedule.result(timeout=5) if schedule is not None else []
            check_bus(gst,pipe)
            if not clock.is_synced():
                raise RuntimeError('Sender reference clock lost sync')
        finally:
            stop.set()
        observation.result()
    if len(clocks) < 2:
        raise RuntimeError('Insufficient independent clock measurements')
    emit('data',steps=steps,clocks=clocks)
    send_file(Path('manifest.csv'),sys.stdout)


def serve(cfg):
    gst,clock = gst_runtime(cfg['ntp_host'])
    with ExitStack() as stack:
        (sender if cfg['worker']=='gst-source' else receiver)(cfg,gst,clock,stack)
