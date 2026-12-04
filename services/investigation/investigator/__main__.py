import argparse
import asyncio
import json
import os
import signal
import time
from pathlib import Path
from confluent_kafka import Consumer
from jsonschema import ValidationError
from .store import Store
from .llm import OpenAILLM
from .evidence import Connector
from .graph import Investigation

HEALTH = Path('/tmp/investigation-health')

async def run():
    providers = [provider for provider, key in (('gpt', 'OPENAI_API_KEY'), ('gemini', 'GEMINI_API_KEY'))
                 if os.getenv(key, '').strip()]
    if not providers:
        raise ValueError('OPENAI_API_KEY or GEMINI_API_KEY is required')
    auto = os.getenv('INVESTIGATION_AUTO_QUEUE', 'false').lower() == 'true' and 'gpt' in providers
    store = Store()
    connector = Connector(os.getenv('CONNECTOR_URL', 'http://connector:8081'))
    consumer = Consumer({'bootstrap.servers':os.getenv('KAFKA_BROKERS','localhost:19092'),
                         'group.id':'investigation-v1','auto.offset.reset':'earliest',
                         'enable.auto.commit':False,'enable.auto.offset.store':False,
                         'max.poll.interval.ms':300000}) if auto else None
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stopped.set)
    try:
        store.recover()
        if consumer: consumer.subscribe(['framework.anomalies.v1'])
        while not stopped.is_set():
            HEALTH.write_text(str(time.time()))
            message = consumer.poll(0.5) if consumer else None
            if message is not None:
                if message.error():
                    raise RuntimeError('kafka_consumer_error')
                try:
                    if len(message.value() or b'') > 2_000_000:
                        raise ValueError('oversize_anomaly')
                    store.enqueue(json.loads(message.value()))
                except (ValueError, TypeError, ValidationError):
                    # Durable rejection with coordinates, not potentially sensitive message contents.
                    store.reject(message.topic(), message.partition(), message.offset(), 'invalid_or_unmatched_anomaly')
                consumer.commit(message=message, asynchronous=False)
            job = store.next(providers)
            if job:
                iid, anomaly, provider = job
                llm = OpenAILLM(provider)
                try:
                    report = await Investigation(store, iid, llm, connector).run(anomaly)
                    print(json.dumps({'investigation_id':iid, 'status':report['status'], 'duration_ms':report['duration_ms']}), flush=True)
                finally:
                    await llm.close()
            await asyncio.sleep(0 if consumer else 1)
    finally:
        HEALTH.unlink(missing_ok=True)
        if consumer: consumer.close()
        await connector.close()
        store.close()

async def check():
    store = Store()
    connector = Connector(os.getenv('CONNECTOR_URL', 'http://connector:8081'))
    try:
        store.db.execute('SELECT attempt_count,metadata FROM investigations LIMIT 0')
        health = await connector.request('GET', '/health')
        if not health.get('healthy'):
            raise RuntimeError('connector_unhealthy')
        print(json.dumps({'postgres':'ok','connector':'ok','api_key_configured':bool(os.getenv('OPENAI_API_KEY'))}))
    finally:
        store.close()
        await connector.close()

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['run','check','retry'], nargs='?', default='run')
    parser.add_argument('--id')
    args = parser.parse_args()
    try:
        if args.command == 'retry':
            if not args.id:
                parser.error('--id is required')
            store = Store()
            try:
                store.retry(args.id)
            finally:
                store.close()
        else:
            asyncio.run(run() if args.command == 'run' else check())
    except Exception as error:
        # Never print provider bodies, log text, credentials or connection strings.
        missing_key = not any(os.getenv(k, '').strip() for k in ('OPENAI_API_KEY', 'GEMINI_API_KEY'))
        message = 'OPENAI_API_KEY or GEMINI_API_KEY is required' if missing_key and args.command == 'run' else type(error).__name__
        print(json.dumps({'status':'failed','error':message}), flush=True)
        raise SystemExit(1)

if __name__ == '__main__':
    main()
