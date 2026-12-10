from fastapi.testclient import TestClient
from uuid import uuid4
from app.main import app

client = TestClient(app)

def test_health():
    assert client.get('/health').json()['status'] == 'ok'

def test_submit_idempotent():
    key=f'pytest-idempotency-{uuid4()}'
    payload={'team':'pytest','gpus':1,'estimated_minutes':5,'priority':'normal','idempotency_key':key}
    first=client.post('/api/jobs',json=payload)
    second=client.post('/api/jobs',json=payload)
    assert first.status_code == 201
    assert first.json()['duplicate'] is False
    assert first.json()['job_id'] == second.json()['job_id']
    assert second.json()['duplicate'] is True

def test_invalid_gpu_request_rejected():
    payload={'team':'pytest','gpus':3,'estimated_minutes':5,'priority':'normal','idempotency_key':f'pytest-invalid-gpu-{uuid4()}'}
    assert client.post('/api/jobs',json=payload).status_code == 422
