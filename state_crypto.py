# -*- coding: utf-8 -*-
"""状态文件静态加密（AES-256-GCM）。

目的：仓库是公开的，但 data/*.json 里是真实持仓权重、净值、本金。
明文提交等于把结果免费公开。这里把 data 目录整体加密后再入库，
仓库里只留 *.json.enc 密文。

密钥来自环境变量 STATE_KEY（base64 的 32 字节），只存在于密钥库，
不写进代码、不写进仓库、不打日志。

用法：
  python state_crypto.py decrypt   # 会话开始: 密文 -> 明文
  python state_crypto.py encrypt   # 提交前: 明文 -> 密文, 并删除明文
  python state_crypto.py check     # 只看状态, 不改动

安全约定：
  - 没有 STATE_KEY: 加密/解密都直接报错退出(exit 2)，绝不静默跳过，
    否则明文会被误提交。
  - 解密失败(AEAD tag 不匹配): 报错退出(exit 3)，绝不静默清空 ——
    账本丢了比报错更糟。
  - 明文文件权限 0600。
"""
import base64
import json
import os
import re
import sys

from Crypto.Cipher import AES
from Crypto.Random import get_random_bytes

DATA_DIR = os.environ.get("DATA_DIR", "data")
ENC_SUFFIX = ".enc"
AAD = b"state-v1"
KEEP_PLAIN = {"latest.json"}          # 每轮重建, 不需要持久化


def _safe(name: str) -> str:
    """日志里只显示文件名形状: 连续 4 位以上数字换成 *, 不打印业务编号。"""
    return re.sub(r"\d{4,}", "****", name)


def _key() -> bytes:
    raw = (os.environ.get("STATE_KEY") or "").strip()
    if not raw:
        print("[CRYPTO] 缺少 STATE_KEY，拒绝继续（防止明文入库）", file=sys.stderr)
        sys.exit(2)
    try:
        k = base64.b64decode(raw)
    except Exception:
        print("[CRYPTO] STATE_KEY 不是合法 base64", file=sys.stderr)
        sys.exit(2)
    if len(k) != 32:
        print(f"[CRYPTO] STATE_KEY 长度 {len(k)}，需要 32 字节", file=sys.stderr)
        sys.exit(2)
    return k


def _targets(exclude_plain: bool) -> list:
    if not os.path.isdir(DATA_DIR):
        return []
    out = []
    for name in sorted(os.listdir(DATA_DIR)):
        if not name.endswith(".json"):
            continue
        if exclude_plain and name in KEEP_PLAIN:
            continue
        out.append(name)
    return out


def encrypt_one(path: str, key: bytes) -> str:
    with open(path, "rb") as f:
        data = f.read()
    nonce = get_random_bytes(12)
    cipher = AES.new(key, AES.MODE_GCM, nonce=nonce)
    cipher.update(AAD)
    ct, tag = cipher.encrypt_and_digest(data)
    blob = {"v": 1, "alg": "AES-256-GCM", "nonce": base64.b64encode(nonce).decode(),
            "tag": base64.b64encode(tag).decode(),
            "ct": base64.b64encode(ct).decode()}
    out = path + ENC_SUFFIX
    with open(out, "w", encoding="utf-8") as f:
        json.dump(blob, f, separators=(",", ":"))
    return out


def decrypt_one(path: str, key: bytes) -> bytes:
    with open(path, encoding="utf-8") as f:
        blob = json.load(f)
    nonce = base64.b64decode(blob["nonce"])
    tag = base64.b64decode(blob["tag"])
    ct = base64.b64decode(blob["ct"])
    cipher = AES.new(key, AES.MODE_GCM, nonce=nonce)
    cipher.update(AAD)
    try:
        return cipher.decrypt_and_verify(ct, tag)
    except ValueError:
        print(f"[CRYPTO] 解密校验失败: {path}（密钥不对或文件被改）", file=sys.stderr)
        sys.exit(3)


def do_decrypt() -> None:
    key = _key()
    n = 0
    for name in os.listdir(DATA_DIR) if os.path.isdir(DATA_DIR) else []:
        if not name.endswith(".json" + ENC_SUFFIX):
            continue
        src = os.path.join(DATA_DIR, name)
        dst = src[: -len(ENC_SUFFIX)]
        # 明文已存在时不覆盖: 本地开发场景下明文更新, 避免被旧密文回滚
        if os.path.exists(dst):
            print(f"[CRYPTO] 跳过 {_safe(name)}（明文已存在）")
            continue
        data = decrypt_one(src, key)
        with open(dst, "wb") as f:
            f.write(data)
        try:
            os.chmod(dst, 0o600)
        except OSError:
            pass
        n += 1
        print(f"[CRYPTO] 解密 {_safe(name)} ({len(data)}B)")
    print(f"[CRYPTO] 解密完成 {n} 个")


def do_encrypt() -> None:
    key = _key()
    n = 0
    for name in _targets(exclude_plain=True):
        src = os.path.join(DATA_DIR, name)
        out = encrypt_one(src, key)
        os.remove(src)
        n += 1
        print(f"[CRYPTO] 加密 {_safe(name)}")
    print(f"[CRYPTO] 加密完成 {n} 个（明文已删除）")


def do_check() -> None:
    if not os.path.isdir(DATA_DIR):
        print("[CRYPTO] data 目录不存在")
        return
    plain = [n for n in os.listdir(DATA_DIR) if n.endswith(".json") and n not in KEEP_PLAIN]
    enc = [n for n in os.listdir(DATA_DIR) if n.endswith(ENC_SUFFIX)]
    print(f"[CRYPTO] 明文 {len(plain)} 个: {plain}")
    print(f"[CRYPTO] 密文 {len(enc)} 个: {enc}")
    if plain and enc:
        print("[CRYPTO] 警告: 明文与密文同时存在")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "check"
    {"decrypt": do_decrypt, "encrypt": do_encrypt, "check": do_check}.get(
        cmd, lambda: print("用法: decrypt|encrypt|check"))()
