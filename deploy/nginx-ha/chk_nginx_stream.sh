#!/usr/bin/env bash
# /etc/keepalived/chk_nginx_stream.sh
# 检查本机 Nginx :8088 负载均衡监听是否健康；连续失败时触发 Keepalived 降权切备
curl -fsS --max-time 2 http://127.0.0.1:8088/nginx-stream-health >/dev/null 2>&1
