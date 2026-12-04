import asyncio
import base64
import json
import os
import threading
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated
from fastapi import FastAPI, HTTPException, Query, Path, Request, Response
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import psycopg
from .models import (SourceConfig,SourceView,Sources,ConnectionTest,Logs,Anomalies,AnomalyView,
                     InvestigationView,Steps,Health,ID,LogMetrics,InvestigationLink,InvestigationRequest)
from .store import Store, ConfigurationBusy
from .connector import Connector, ConnectorError

LIMIT=Annotated[int,Query(ge=1,le=200)]
IDENTIFIER=Annotated[str,Path(min_length=1,max_length=256,pattern=r'^[A-Za-z0-9][A-Za-z0-9._:/-]*$')]

def encode_cursor(row,source_id):
    return base64.urlsafe_b64encode(json.dumps([row['created_at'].isoformat(),row['anomaly']['anomaly_id'],source_id]).encode()).decode()

def decode_cursor(token,source_id):
    if token is None:return None
    try:
        values=json.loads(base64.b64decode(token,altchars=b'-_',validate=True))
        if not isinstance(values,list) or len(values)!=3 or values[2]!=source_id:raise ValueError()
        stamp=datetime.fromisoformat(values[0])
        if stamp.tzinfo is None or not isinstance(values[1],str) or not 1<=len(values[1])<=256:raise ValueError()
        return stamp,values[1]
    except (ValueError,TypeError,KeyError):
        raise HTTPException(400,'Invalid pagination cursor') from None

def create_app(store=None,connector=None):
    injected=store is not None
    store=store or Store()
    connector=connector or Connector(os.getenv('CONNECTOR_URL','http://connector:8081'))
    source_id=os.getenv('SOURCE_ID','demo')
    stop=threading.Event()

    def apply(db,config,force=False):
        try:
            current=connector.request('GET','/configuration')
            if force or current!=config.connector_payload():
                current=connector.request('PUT','/configuration',json=config.connector_payload())
            if current!=config.connector_payload(): raise ConnectorError()
            store.source_status(db,config.source_id)
        except ConnectorError:
            store.source_status(db,config.source_id,'Connector configuration could not be applied')
            raise

    def reconcile():
        while not stop.is_set():
            try:
                with store.configuration_lock() as db:
                    rows=store.sources()
                    if len(rows)==1 and rows[0]['source_id']==source_id:
                        row=rows[0]
                        config=SourceConfig(**{k:row[k] for k in SourceConfig.model_fields})
                        apply(db,config)
            except Exception:
                pass  # Dependency errors are exposed by health/source endpoints, never raw exceptions.
            stop.wait(5)

    @asynccontextmanager
    async def lifespan(app):
        thread=None
        if not injected:
            thread=threading.Thread(target=reconcile,daemon=True);thread.start()
        yield
        stop.set()
        if thread:await asyncio.to_thread(thread.join,45)
        connector.close()

    app=FastAPI(title='LG Ten API',version='1.0.0',lifespan=lifespan)
    origins=os.getenv('DASHBOARD_ORIGINS','http://localhost:3000,http://127.0.0.1:3000').split(',')
    app.add_middleware(CORSMiddleware,allow_origins=origins,allow_credentials=False,
                       allow_methods=['GET','POST'],allow_headers=['Content-Type'])

    @app.middleware('http')
    async def bounds(request,call_next):
        if request.headers.get('origin') and request.headers['origin'] not in origins and request.method=='POST':
            return JSONResponse(status_code=403,content={'detail':'Origin is not allowed'})
        if request.method=='POST':
            body=bytearray()
            async for chunk in request.stream():
                body.extend(chunk)
                if len(body)>8192:return JSONResponse(status_code=413,content={'detail':'Request body too large'})
            request._body=bytes(body)
        response=await call_next(request)
        response.headers['Cache-Control']='no-store'
        return response

    @app.exception_handler(RequestValidationError)
    async def invalid(request,error):
        return JSONResponse(status_code=422,content={'detail':[{'loc':e['loc'],'type':e['type'],'msg':e['msg']} for e in error.errors()]})
    @app.exception_handler(psycopg.Error)
    async def database_error(request,error):
        return JSONResponse(status_code=503,content={'detail':'Database unavailable'})
    @app.exception_handler(ConnectorError)
    async def connector_error(request,error):
        return JSONResponse(status_code=error.status,content={'detail':'Connector rejected the request' if error.status==400 else 'Connector or source unavailable'})
    @app.exception_handler(ConfigurationBusy)
    async def busy(request,error):
        return JSONResponse(status_code=409,content={'detail':'Source configuration is being updated; retry shortly'})
    @app.exception_handler(ResponseValidationError)
    async def invalid_response(request,error):
        return JSONResponse(status_code=502,content={'detail':'Stored or upstream data violates its contract'})

    @app.get('/ready')
    def ready():
        store.healthy()
        return {'ready': True}

    @app.get('/health',response_model=Health)
    def health(response:Response):
        pg,upstream='ok','ok'
        try:store.healthy()
        except psycopg.Error:pg='unavailable'
        try:
            if not connector.request('GET','/health',timeout=5).get('healthy'):upstream='unavailable'
        except ConnectorError:upstream='unavailable'
        good=pg==upstream=='ok'
        response.status_code=200 if good else 503
        return dict(status='ok' if good else 'degraded',api='ok',postgres=pg,connector=upstream)

    def check_source(config):
        if config.source_id!=source_id:raise HTTPException(409,'This MVP supports only the configured SOURCE_ID')

    @app.post('/sources/test',response_model=ConnectionTest)
    def test_source(config:SourceConfig):
        check_source(config)
        result=connector.request('POST','/configuration/test',json=config.connector_payload())
        if result.get('connected') is not True:raise ConnectorError()
        return {'connected':True,'source_id':config.source_id}

    @app.post('/sources',response_model=SourceView)
    def configure_source(config:SourceConfig):
        check_source(config)
        # Test without mutation first. Persist desired state before applying it;
        # reconciliation repairs an interrupted connector update after restart.
        with store.configuration_lock() as db:
            if any(r['source_id']!=source_id for r in store.sources()):raise HTTPException(409,'Only one source is supported')
            result=connector.request('POST','/configuration/test',json=config.connector_payload())
            if result.get('connected') is not True:raise ConnectorError()
            store.save_source(db,config)
            apply(db,config,force=True)
        return store.sources()[0]

    @app.get('/sources',response_model=Sources)
    def sources():
        rows=store.sources()
        try:health=connector.request('GET','/health',timeout=5);current=connector.request('GET','/configuration')
        except ConnectorError:health={};current={}
        for row in rows:
            expected={k:row[k] for k in ('source_id','endpoint','index_pattern','credentials_env_ref')}
            if not health.get('healthy') or current!=expected:
                row['status']='error';row['last_error']='Connector unavailable or configuration not synchronized'
        return {'items':rows}

    @app.get('/logs',response_model=Logs)
    def logs(limit:LIMIT=50,cursor:Annotated[str|None,Query(max_length=2048)]=None):
        params={'limit':limit}
        if cursor:params['cursor']=cursor
        return connector.request('GET','/logs',params=params)

    @app.get('/logs/metrics',response_model=LogMetrics)
    def log_metrics(minutes: Annotated[int, Query()] = 15):
        if minutes not in (5, 15, 60):
            raise HTTPException(422,'minutes must be 5, 15 or 60')
        return connector.request('GET','/logs/metrics',params={'minutes':minutes})

    @app.post('/anomalies/{identifier:path}/investigation',response_model=InvestigationLink)
    def ensure_investigation(identifier: IDENTIFIER, request: InvestigationRequest | None = None):
        requested = request.provider if request else None
        provider = requested or 'gpt'
        configured = provider == 'gpt' or os.getenv('GEMINI_ENABLED') == 'true'
        row = store.ensure_investigation(identifier, provider, configured)
        if row is None:
            if store.anomaly(identifier) is None:
                raise HTTPException(404, 'Anomaly not found')
            raise HTTPException(503, 'Gemini requires GEMINI_API_KEY in the worker environment')
        if requested and row['provider'] != provider:
            raise HTTPException(409, 'This anomaly already has an investigation with another provider')
        return {key: row[key] for key in ('investigation_id', 'status')}

    @app.get('/anomalies',response_model=Anomalies)
    def anomalies(limit:LIMIT=50,cursor:Annotated[str|None,Query(max_length=2048)]=None,source_id:ID|None=None):
        rows=store.anomalies(limit,decode_cursor(cursor,source_id),source_id)
        more=len(rows)>limit;rows=rows[:limit]
        return {'items':rows,'next_cursor':encode_cursor(rows[-1],source_id) if more else None}

    @app.get('/anomalies/{identifier:path}',response_model=AnomalyView)
    def anomaly(identifier:IDENTIFIER):
        row=store.anomaly(identifier)
        if row is None:raise HTTPException(404,'Anomaly not found')
        return row

    @app.get('/investigations/{identifier:path}/steps',response_model=Steps)
    def steps(identifier:IDENTIFIER,after:Annotated[int,Query(ge=-1)]=-1,limit:LIMIT=100):
        row=store.investigation(identifier)
        if row is None:raise HTTPException(404,'Investigation not found')
        events=store.steps(identifier,after,limit)
        more=len(events)>limit;events=events[:limit]
        return {'items':events,'next_after':events[-1]['sequence'] if more else None,'investigation_status':row['status']}

    @app.get('/investigations/{identifier:path}',response_model=InvestigationView)
    def investigation(identifier:IDENTIFIER):
        row=store.investigation(identifier)
        if row is None:raise HTTPException(404,'Investigation not found')
        return row

    return app

app=create_app()
