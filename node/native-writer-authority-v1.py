"""Candidate-only native authority probe, no credential access or external calls."""
import urllib.error
import urllib.request

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None

def chosen_locally(port=8460):
    """Native Nitro chosen health on loopback; return False on any uncertainty."""
    if port!=8460:return False
    try:
        opener=urllib.request.build_opener(NoRedirect)
        request=urllib.request.Request("http://127.0.0.1:8460/",method="GET")
        with opener.open(request,timeout=1.0) as response:
            return response.status==200
    except (OSError,ValueError,urllib.error.URLError):
        return False
