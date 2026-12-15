import argparse
import gzip
import sys
import time
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0"
)


def log(msg):
    line = f"{datetime.now(timezone.utc).isoformat()} {msg}"
    print(line, flush=True)


def fetch(url, timeout):
    req = Request(url, method="GET")
    req.add_header("Accept-Encoding", "gzip")
    req.add_header("User-Agent", USER_AGENT)
    with urlopen(req, timeout=timeout) as resp:
        data = resp.read()
        if resp.headers.get("Content-Encoding") == "gzip":
            data = gzip.decompress(data)
        return data.decode("utf-8", errors="replace")


def post(url, xml_bytes, timeout):
    req = Request(url, data=xml_bytes, method="POST")
    req.add_header("Content-Type", "application/xml")
    req.add_header("Content-Length", str(len(xml_bytes)))
    req.add_header("User-Agent", USER_AGENT)
    try:
        with urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")
    except URLError as e:
        return 0, str(e)


def loop(agent_url, lab_url, machine_id, api_key, interval, assets_interval):
    current_url = f"{agent_url}/current"
    ingest_url = f"{lab_url}/ingest/{machine_id}?api_key={api_key}"
    assets_url = f"{lab_url}/ingest/{machine_id}?api_key={api_key}&doc_type=assets"
    assets_source = f"{agent_url}/assets"

    log(f"forwarder starting: {current_url} -> {ingest_url}")
    last_assets = 0.0
    while True:
        start = time.time()
        try:
            xml = fetch(current_url, timeout=10)
            status, body = post(ingest_url, xml.encode("utf-8"), timeout=15)
            if status == 200:
                log(f"current {len(xml)} bytes OK")
            else:
                log(f"current {len(xml)} bytes HTTP {status}: {body[:200]}")

            if assets_interval > 0 and (start - last_assets) >= assets_interval:
                try:
                    asset_xml = fetch(assets_source, timeout=15)
                    astatus, abody = post(assets_url, asset_xml.encode("utf-8"), timeout=15)
                    log(f"assets {len(asset_xml)} bytes HTTP {astatus}: {abody[:200]}")
                except Exception as e:
                    log(f"assets failed: {e}")
                last_assets = start
        except Exception as e:
            log(f"poll failed: {e}")

        elapsed = time.time() - start
        sleep = max(0, interval - elapsed)
        time.sleep(sleep)


def main():
    parser = argparse.ArgumentParser(description="MTConnect raw XML forwarder")
    parser.add_argument("--agent-url", default="http://localhost:5000", help="MTConnect agent base URL")
    parser.add_argument("--lab-url", default="https://mtconnect-lab.fehustn.cc", help="MTConnect Lab ingest base URL")
    parser.add_argument("--machine-id", required=True, help="Machine id registered in MTConnect Lab")
    parser.add_argument("--api-key", required=True, help="API key for the machine")
    parser.add_argument("--interval", type=int, default=5, help="Seconds between /current polls")
    parser.add_argument("--assets-interval", type=int, default=60, help="Seconds between /assets polls; 0 disables")
    args = parser.parse_args()

    loop(
        agent_url=args.agent_url.rstrip("/"),
        lab_url=args.lab_url.rstrip("/"),
        machine_id=args.machine_id,
        api_key=args.api_key,
        interval=args.interval,
        assets_interval=args.assets_interval,
    )


if __name__ == "__main__":
    main()
