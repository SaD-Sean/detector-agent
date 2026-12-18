"""Exercise the real Monitor on loopback with temporary output storage."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading
from websockets.sync.client import connect
from websockets.sync.server import serve
from detector_agent.__main__ import handle, authorize

with tempfile.TemporaryDirectory() as directory:
    os.environ.update(MONITOR_OUTPUT_DIRECTORY=directory)
    data = Path("../monitor/configs/deployment.json").read_text()
    cfg = dict(content=data, format='json', id='local', version='V1',
               sha256=hashlib.sha256(data.encode()).hexdigest())
    device = dict(device_id='gyroscope', sensor='gyroscope')
    start = dict(type='start', protocol=1, stream_id='test', algorithm_id='smed', system_version='1',
                 configuration=cfg, inputs=[dict(**device, sample_rate_hz=10, channels={'x':{'unit':'rad/s'}})])
    with serve(handle, '127.0.0.1', 0, process_request=authorize) as server:
        url = f'ws://127.0.0.1:{server.socket.getsockname()[1]}/v1/stream'
        threading.Thread(target=server.serve_forever, daemon=True).start()
        with connect(url, proxy=None) as ws:
            ws.send(json.dumps(dict(type="get_configuration", stream_id="read", protocol=1,
                                    algorithm_id="smed", system_version="1")))
            config = json.loads(ws.recv(timeout=5))
            assert config["type"] == "configuration" and config["sha256"] == cfg["sha256"]
            assert config["content"] == data
        for case in ('bad_hash','gap','disconnect','valid'):
            with connect(url, proxy=None) as ws:
                def read():
                    return json.loads(ws.recv(timeout=5))
                request = start if case != 'bad_hash' else dict(start, configuration=dict(cfg,sha256='bad'))
                ws.send(json.dumps(request))
                ready = read()
                if case == 'bad_hash':
                    assert ready['type']=='error'
                    continue
                assert ready.get('config_sha256') == cfg['sha256'], ready
                if case=='disconnect':
                    continue
                samples = [dict(**device,session_id='s1',seq=i,t_s=1700000000+i/10,
                                values={'x':float(i>=18)},context={}) for i in range(25)]
                samples[-1]['values']['x'] = None
                ws.send(json.dumps(dict(type='telemetry', stream_id='test',
                                        samples=samples[1:] if case=='gap' else samples)))
                if case=='gap':
                    assert read()['type']=='error'
                    continue
                ws.send(json.dumps(dict(type='finish',stream_id='test',final_seq={'gyroscope':24})))
                items=[]
                while True:
                    result=read()
                    if result['type']=='completed':
                        break
                    assert result['type']=='results', result
                    items.extend(result['items'])
                scores=[i for i in items if i['type']=='score']
                assert len(scores)==25 and scores[13]['value'] is None and scores[14]['value']==0
                assert scores[-1]['ready'] is False and scores[-1]['value'] is None
                assert scores[18]['value']==1 and result['result_count']==len(items)
                assert [i['kind'] for i in items if i['type']=='alert']==['opened','closed']
                assert sum(i.get('final') is True for i in items)==1
        server.shutdown()
print('WebSocket smoke passed')
