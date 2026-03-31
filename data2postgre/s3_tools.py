#!/usr/bin/env python3
"""
s3_tools.py — helpers for Amazon S3 и S3‑совместимые хранилища (Backblaze B2 и др.).

Команды CLI:
- put-file    : загрузить локальный файл
- put-string  : загрузить строку как объект
- put-df      : загрузить pandas DataFrame (из .pkl) как CSV
- get-file    : скачать объект в файл
- ls          : перечислить объекты под префиксом
- presign     : сгенерировать presigned URL (GET/PUT)
- rm          : удалить один объект
- rm-r        : рекурсивно удалить все объекты под префиксом

Аутентификация (приоритет):
 1) Флаги CLI: --access-key / --secret-key [/ --session-token]
 2) Профиль:   --profile (из ~/.aws/credentials, ~/.aws/config)
 3) Переменные окружения: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN
 4) Стандартная цепочка boto3 (EC2/ECS role и т.п.)

Кастомный endpoint для S3‑совместимых провайдеров: --endpoint
(или env: S3_ENDPOINT_URL / AWS_ENDPOINT_URL_S3)
"""
from __future__ import annotations

import io
import os
import sys
import argparse
from typing import Optional, Dict, Any, List

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from mimetypes import guess_type

# ---------- Session / client ----------

def _make_session(region: Optional[str], profile: Optional[str], access_key: Optional[str], secret_key: Optional[str], session_token: Optional[str]):
    if access_key and secret_key:
        return boto3.session.Session(
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            aws_session_token=session_token,
            region_name=region,
        )
    if profile:
        return boto3.session.Session(profile_name=profile, region_name=region)
    return boto3.session.Session(region_name=region)

def _client(region: Optional[str] = None,
            endpoint_url: Optional[str] = None,
            profile: Optional[str] = None,
            access_key: Optional[str] = None,
            secret_key: Optional[str] = None,
            session_token: Optional[str] = None):
    region = region or os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1"
    endpoint_url = endpoint_url or os.getenv("S3_ENDPOINT_URL") or os.getenv("AWS_ENDPOINT_URL_S3")
    cfg = Config(
        region_name=region,
        retries={"max_attempts": 10, "mode": "standard"},
        s3={"addressing_style": "virtual"}  # при необходимости смените на 'path'
    )
    sess = _make_session(region, profile, access_key, secret_key, session_token)
    return sess.client("s3", config=cfg, endpoint_url=endpoint_url)

# ---------- Core helpers ----------

def upload_file(bucket: str, key: str, filename: str, *, region: Optional[str]=None, endpoint_url: Optional[str]=None,
                content_type: Optional[str]=None, encrypt: bool=True, cache_control: Optional[str]=None,
                extra_args: Optional[Dict[str, Any]]=None, profile: Optional[str]=None,
                access_key: Optional[str]=None, secret_key: Optional[str]=None, session_token: Optional[str]=None) -> None:
    s3 = _client(region, endpoint_url, profile, access_key, secret_key, session_token)
    ct = content_type or guess_type(filename)[0] or "application/octet-stream"
    args = {"ACL": "private", "ContentType": ct}
    if encrypt:
        args.update({"ServerSideEncryption": "AES256"})
    if cache_control:
        args.update({"CacheControl": cache_control})
    if extra_args:
        args.update(extra_args)
    s3.upload_file(filename, bucket, key, ExtraArgs=args)

def upload_text(bucket: str, key: str, text: str, *, region: Optional[str]=None, endpoint_url: Optional[str]=None,
                content_type: str="text/plain; charset=utf-8", encrypt: bool=True, cache_control: Optional[str]=None,
                extra_args: Optional[Dict[str, Any]]=None, profile: Optional[str]=None,
                access_key: Optional[str]=None, secret_key: Optional[str]=None, session_token: Optional[str]=None) -> None:
    s3 = _client(region, endpoint_url, profile, access_key, secret_key, session_token)
    args = {"ACL": "private", "ContentType": content_type}
    if encrypt:
        args.update({"ServerSideEncryption": "AES256"})
    if cache_control:
        args.update({"CacheControl": cache_control})
    if extra_args:
        args.update(extra_args)
    s3.put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"), **args)

def upload_dataframe_csv(bucket: str, key: str, df, *, region: Optional[str]=None, endpoint_url: Optional[str]=None,
                         index: bool=False, na_rep: str="", encrypt: bool=True, cache_control: Optional[str]=None,
                         csv_kwargs: Optional[Dict[str, Any]]=None, profile: Optional[str]=None,
                         access_key: Optional[str]=None, secret_key: Optional[str]=None, session_token: Optional[str]=None) -> None:
    buf = io.StringIO()
    kwargs = {"index": index}
    if na_rep:
        kwargs["na_rep"] = na_rep
    if csv_kwargs:
        kwargs.update(csv_kwargs)
    df.to_csv(buf, **kwargs)
    upload_text(bucket, key, buf.getvalue(), region=region, endpoint_url=endpoint_url,
                content_type="text/csv; charset=utf-8", encrypt=encrypt, cache_control=cache_control,
                profile=profile, access_key=access_key, secret_key=secret_key, session_token=session_token)

def download_file(bucket: str, key: str, dest: str, *, region: Optional[str]=None, endpoint_url: Optional[str]=None,
                  profile: Optional[str]=None, access_key: Optional[str]=None, secret_key: Optional[str]=None, session_token: Optional[str]=None) -> None:
    s3 = _client(region, endpoint_url, profile, access_key, secret_key, session_token)
    os.makedirs(os.path.dirname(os.path.abspath(dest)) or ".", exist_ok=True)
    s3.download_file(bucket, key, dest)

def list_objects(bucket: str, prefix: str="", *, region: Optional[str]=None, endpoint_url: Optional[str]=None, max_keys: int=1000,
                 profile: Optional[str]=None, access_key: Optional[str]=None, secret_key: Optional[str]=None, session_token: Optional[str]=None):
    s3 = _client(region, endpoint_url, profile, access_key, secret_key, session_token)
    kwargs = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": max_keys}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(**kwargs):
        for item in page.get("Contents", []):
            yield {"Key": item["Key"], "Size": item["Size"]}


def list_files_in_directory(bucket: str, directory: str="", *, region: Optional[str]=None,
                            endpoint_url: Optional[str]=None, max_keys: int=1000,
                            profile: Optional[str]=None, access_key: Optional[str]=None,
                            secret_key: Optional[str]=None, session_token: Optional[str]=None):
    s3 = _client(region, endpoint_url, profile, access_key, secret_key, session_token)

    # Нормализуем "директорию" в префикс
    prefix = directory
    if prefix and not prefix.endswith("/"):
        prefix += "/"

    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix,
        Delimiter="/",
        MaxKeys=max_keys,
    ):
        for item in page.get("Contents", []):
            key = item["Key"]

            # иногда S3-compatible storage может вернуть сам "каталог" как объект вида dir/
            if key == prefix:
                continue

            yield {
                "Key": key,
                "Size": item["Size"],
                "Filename": key[len(prefix):] if prefix else key,
            }

def presigned_url(bucket: str, key: str, *, method: str="get", expires_in: int=3600, region: Optional[str]=None, endpoint_url: Optional[str]=None,
                  profile: Optional[str]=None, access_key: Optional[str]=None, secret_key: Optional[str]=None, session_token: Optional[str]=None) -> str:
    s3 = _client(region, endpoint_url, profile, access_key, secret_key, session_token)
    if method.lower() == "get":
        return s3.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=expires_in)
    elif method.lower() == "put":
        return s3.generate_presigned_url("put_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=expires_in)
    else:
        raise ValueError("method must be 'get' or 'put'")

def delete_object(bucket: str, key: str, *, region: Optional[str]=None, endpoint_url: Optional[str]=None,
                  profile: Optional[str]=None, access_key: Optional[str]=None, secret_key: Optional[str]=None, session_token: Optional[str]=None) -> None:
    s3 = _client(region, endpoint_url, profile, access_key, secret_key, session_token)
    s3.delete_object(Bucket=bucket, Key=key)

def delete_prefix(bucket: str, prefix: str, *, region: Optional[str]=None, endpoint_url: Optional[str]=None, dry_run: bool=False,
                  profile: Optional[str]=None, access_key: Optional[str]=None, secret_key: Optional[str]=None, session_token: Optional[str]=None) -> int:
    s3 = _client(region, endpoint_url, profile, access_key, secret_key, session_token)
    paginator = s3.get_paginator("list_objects_v2")
    deleted = 0
    batch: List[dict] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            batch.append({"Key": obj["Key"]})
            if len(batch) == 1000:
                if not dry_run:
                    s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
                deleted += len(batch)
                batch.clear()
    if batch:
        if not dry_run:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
        deleted += len(batch)
    return deleted

# ---------- CLI ----------

def _add_auth_args(sp: argparse.ArgumentParser):
    sp.add_argument("--profile", help="AWS profile name (из ~/.aws/credentials)")
    sp.add_argument("--access-key", help="Access key ID (⚠️ попадет в историю команд)")
    sp.add_argument("--secret-key", help="Secret access key (⚠️ попадет в историю команд)")
    sp.add_argument("--session-token", help="Session token (если временные ключи)")

def _add_common_net_args(sp: argparse.ArgumentParser):
    sp.add_argument("--region", help="Регион (напр., us-west-004, eu-central-003)")
    sp.add_argument("--endpoint", help="S3‑совместимый endpoint URL (напр., https://s3.us-west-004.backblazeb2.com)")

def _cli():
    p = argparse.ArgumentParser(description="S3 / S3‑compatible helpers")
    sub = p.add_subparsers(dest="cmd", required=True)

    # put-file
    p_up = sub.add_parser("put-file", help="Upload local file")
    p_up.add_argument("--bucket", required=True)
    p_up.add_argument("--key", required=True)
    p_up.add_argument("--file", required=True, dest="filename")
    p_up.add_argument("--content-type")
    p_up.add_argument("--cache-control")
    p_up.add_argument("--no-encrypt", action="store_true")
    _add_common_net_args(p_up); _add_auth_args(p_up)

    # put-string
    p_puts = sub.add_parser("put-string", help="Upload a short text as object")
    p_puts.add_argument("--bucket", required=True)
    p_puts.add_argument("--key", required=True)
    p_puts.add_argument("--text", required=True)
    p_puts.add_argument("--content-type", default="text/plain; charset=utf-8")
    p_puts.add_argument("--cache-control")
    p_puts.add_argument("--no-encrypt", action="store_true")
    _add_common_net_args(p_puts); _add_auth_args(p_puts)

    # put-df
    p_putdf = sub.add_parser("put-df", help="Upload CSV from a DataFrame stored as a .pkl")
    p_putdf.add_argument("--bucket", required=True)
    p_putdf.add_argument("--key", required=True)
    p_putdf.add_argument("--pickle", required=True, help="Path to a .pkl with a pandas DataFrame")
    p_putdf.add_argument("--index", action="store_true")
    p_putdf.add_argument("--na-rep", default="")
    p_putdf.add_argument("--cache-control")
    p_putdf.add_argument("--no-encrypt", action="store_true")
    _add_common_net_args(p_putdf); _add_auth_args(p_putdf)

    # get-file
    p_dl = sub.add_parser("get-file", help="Download object to local path")
    p_dl.add_argument("--bucket", required=True)
    p_dl.add_argument("--key", required=True)
    p_dl.add_argument("--dest", required=True)
    _add_common_net_args(p_dl); _add_auth_args(p_dl)

    # ls
    p_ls = sub.add_parser("ls", help="List objects under prefix")
    p_ls.add_argument("--bucket", required=True)
    p_ls.add_argument("--prefix", default="")
    _add_common_net_args(p_ls); _add_auth_args(p_ls)

    # presign
    p_sig = sub.add_parser("presign", help="Create a presigned URL")
    p_sig.add_argument("--bucket", required=True)
    p_sig.add_argument("--key", required=True)
    p_sig.add_argument("--method", choices=["get","put"], default="get")
    p_sig.add_argument("--expires", type=int, default=3600)
    _add_common_net_args(p_sig); _add_auth_args(p_sig)

    # rm (single)
    p_rm = sub.add_parser("rm", help="Delete a single object")
    p_rm.add_argument("--bucket", required=True)
    p_rm.add_argument("--key", required=True)
    _add_common_net_args(p_rm); _add_auth_args(p_rm)

    # rm-r (recursive by prefix)
    p_rmr = sub.add_parser("rm-r", help="Recursively delete by prefix")
    p_rmr.add_argument("--bucket", required=True)
    p_rmr.add_argument("--prefix", required=True)
    p_rmr.add_argument("--dry-run", action="store_true")
    _add_common_net_args(p_rmr); _add_auth_args(p_rmr)

    args = p.parse_args()

    try:
        if args.cmd == "put-file":
            upload_file(args.bucket, args.key, args.filename,
                        region=args.region, endpoint_url=args.endpoint,
                        content_type=args.content_type, cache_control=args.cache_control,
                        encrypt=not args.no_encrypt,
                        profile=args.profile, access_key=args.access_key, secret_key=args.secret_key, session_token=args.session_token)
            print(f"✅ Uploaded file to s3://{args.bucket}/{args.key}")
        elif args.cmd == "put-string":
            upload_text(args.bucket, args.key, args.text,
                        region=args.region, endpoint_url=args.endpoint,
                        content_type=args.content_type, cache_control=args.cache_control,
                        encrypt=not args.no_encrypt,
                        profile=args.profile, access_key=args.access_key, secret_key=args.secret_key, session_token=args.session_token)
            print(f"✅ Uploaded text to s3://{args.bucket}/{args.key}")
        elif args.cmd == "put-df":
            import pandas as pd
            df = pd.read_pickle(args.pickle)
            upload_dataframe_csv(args.bucket, args.key, df,
                                 region=args.region, endpoint_url=args.endpoint,
                                 index=bool(args.index), na_rep=args.na_rep, cache_control=args.cache_control,
                                 encrypt=not args.no_encrypt,
                                 profile=args.profile, access_key=args.access_key, secret_key=args.secret_key, session_token=args.session_token)
            print(f"✅ Uploaded DataFrame CSV to s3://{args.bucket}/{args.key}")
        elif args.cmd == "get-file":
            download_file(args.bucket, args.key, args.dest,
                          region=args.region, endpoint_url=args.endpoint,
                          profile=args.profile, access_key=args.access_key, secret_key=args.secret_key, session_token=args.session_token)
            print(f"✅ Downloaded s3://{args.bucket}/{args.key} -> {args.dest}")
        elif args.cmd == "ls":
            count = 0
            for item in list_objects(args.bucket, args.prefix,
                                     region=args.region, endpoint_url=args.endpoint,
                                     profile=args.profile, access_key=args.access_key, secret_key=args.secret_key, session_token=args.session_token):
                print(f"{item['Size']:>12}  {item['Key']}")
                count += 1
            if count == 0:
                print("(no objects)")
        elif args.cmd == "presign":
            url = presigned_url(args.bucket, args.key, method=args.method, expires_in=args.expires,
                                region=args.region, endpoint_url=args.endpoint,
                                profile=args.profile, access_key=args.access_key, secret_key=args.secret_key, session_token=args.session_token)
            print(url)
        elif args.cmd == "rm":
            delete_object(args.bucket, args.key,
                          region=args.region, endpoint_url=args.endpoint,
                          profile=args.profile, access_key=args.access_key, secret_key=args.secret_key, session_token=args.session_token)
            print(f"🗑️  Deleted s3://{args.bucket}/{args.key}")
        elif args.cmd == "rm-r":
            removed = delete_prefix(args.bucket, args.prefix,
                                    region=args.region, endpoint_url=args.endpoint, dry_run=args.dry_run,
                                    profile=args.profile, access_key=args.access_key, secret_key=args.secret_key, session_token=args.session_token)
            msg = "(dry-run) Would delete" if args.dry_run else "Deleted"
            print(f"🗑️  {msg} {removed} objects under s3://{args.bucket}/{args.prefix}")
    except ClientError as e:
        print(f"❌ AWS error: {e}", file=sys.stderr)
        sys.exit(2)

if __name__ == "__main__":
    _cli()
