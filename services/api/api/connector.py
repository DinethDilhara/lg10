import json
import httpx

class ConnectorError(Exception):
    def __init__(self,status=502): self.status=status

class Connector:
    def __init__(self,url):
        self.client=httpx.Client(base_url=url,timeout=httpx.Timeout(40,connect=5),follow_redirects=False)
    def request(self,method,path,**kwargs):
        try:
            with self.client.stream(method,path,**kwargs) as response:
                if response.status_code>=400:
                    raise ConnectorError(400 if response.status_code==400 else 502)
                data=bytearray()
                for chunk in response.iter_bytes():
                    data.extend(chunk)
                    if len(data)>8_000_000: raise ConnectorError()
            return json.loads(data)
        except (httpx.HTTPError,ValueError):
            raise ConnectorError() from None
    def close(self): self.client.close()
