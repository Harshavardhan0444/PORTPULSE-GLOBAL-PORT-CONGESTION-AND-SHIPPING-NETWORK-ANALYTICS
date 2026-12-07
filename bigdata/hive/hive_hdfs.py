"""Optional Hadoop HDFS and Apache Hive status checks and registration helpers.
Never simulates or fakes service availability.
"""
from __future__ import annotations
import os
from urllib.parse import urlparse
import socket
import requests


def check_tcp_endpoint(uri: str, timeout: float = 1.5) -> tuple[bool, str]:
    if not uri:
        return False, "Not configured"
    try:
        parsed = urlparse(uri)
        host = parsed.hostname or uri.split(":")[0]
        port = parsed.port
        if not port:
            if parsed.scheme == "hdfs":
                port = 9000
            elif parsed.scheme in ("thrift", "hive2"):
                port = 9083
            elif parsed.scheme == "http":
                port = 9870
            else:
                return False, f"No port specified in {uri}"
        with socket.create_connection((host, port), timeout=timeout):
            return True, f"Reachable at {host}:{port}"
    except Exception as exc:
        return False, f"Unavailable ({exc})"


def check_hdfs_status(hdfs_namenode_url: str) -> dict:
    if not hdfs_namenode_url:
        return {
            "configured": False,
            "available": False,
            "mode": "Local File-Based Parquet Data Lake",
            "detail": "HDFS_NAMENODE_URL is not configured; using local datasets/processed/ Parquet storage.",
        }
    ok, msg = check_tcp_endpoint(hdfs_namenode_url)
    return {
        "configured": True,
        "available": ok,
        "mode": "Hadoop HDFS" if ok else "Local Fallback (HDFS unreachable)",
        "detail": msg,
        "url": hdfs_namenode_url,
    }


def check_hive_status(hive_metastore_uri: str) -> dict:
    if not hive_metastore_uri:
        return {
            "configured": False,
            "available": False,
            "detail": "HIVE_METASTORE_URI is not configured; Spark SQL runs on registered Parquet temp views.",
        }
    ok, msg = check_tcp_endpoint(hive_metastore_uri)
    return {
        "configured": True,
        "available": ok,
        "detail": msg,
        "uri": hive_metastore_uri,
    }


def upload_directory_to_webhdfs(local_dir: str, webhdfs_url: str, hdfs_path: str) -> tuple[bool, str]:
    """Optional WebHDFS upload when HDFS WebHDFS endpoint is provided."""
    if not webhdfs_url or not webhdfs_url.startswith("http"):
        return False, "WebHDFS HTTP URL not configured"
    try:
        base = webhdfs_url.rstrip("/")
        for root, _, files in os.walk(local_dir):
            for fname in files:
                if not fname.endswith(".parquet"):
                    continue
                target = f"{base}/webhdfs/v1{hdfs_path.rstrip('/')}/{fname}?op=CREATE&overwrite=true"
                resp = requests.put(target, allow_redirects=False, timeout=10)
                if resp.status_code in (307, 201):
                    loc = resp.headers.get("Location", target)
                    with open(os.path.join(root, fname), "rb") as fh:
                        put_resp = requests.put(loc, data=fh, timeout=30)
                        if put_resp.status_code not in (200, 201):
                            return False, f"WebHDFS write failed ({put_resp.status_code})"
        return True, f"Synced Parquet files to {hdfs_path}"
    except Exception as exc:
        return False, f"HDFS sync failed: {exc}"
