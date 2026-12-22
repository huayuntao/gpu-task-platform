#!/bin/bash
# 用法：scripts/serve.sh deps | test | start | stop | status
#   deps   启动 MySQL、Redis、RabbitMQ（都只监听本机）
#   start  启动两份平台（8070、8071）和一台执行机；stop 不停 MySQL、Redis、RabbitMQ
# 只按自己记下的进程号停止程序
cd "$(dirname "$0")/.." || exit 1
export LC_ALL=C.UTF-8      # 否则 Java 日志里的中文会变成问号
export TZ=Asia/Shanghai    # 日志时间和数据库里的时间一致，排查问题时才能对上
PY=${PY:-/root/miniconda3/bin/python}
TASK_PYTHON=${TASK_PYTHON:-/root/autodl-tmp/venv/bin/python}             # 装了 PyTorch 和 Optuna 的 Python
export SUGGEST_COMMAND=${SUGGEST_COMMAND:-$TASK_PYTHON,$PWD/search/suggest.py}
PORTS=${PORTS:-8070 8071}
DB='connectionTimeZone=%2B08:00&forceConnectionTimeZoneToSession=true&connectTimeout=3000&socketTimeout=15000'

alive() { [ -f "run/$1.pid" ] && kill -0 "$(cat "run/$1.pid")" 2>/dev/null; }
ready() { curl -sf -o /dev/null "http://127.0.0.1:$1/index.html"; }

start_mysql() {
  mysqladmin ping --silent >/dev/null 2>&1 && return
  install -d -o mysql -g mysql /var/run/mysqld
  mysqld --user=mysql --daemonize --pid-file=/var/run/mysqld/mysqld.pid || exit 1
}

start_redis() {
  redis-cli -h 127.0.0.1 ping >/dev/null 2>&1 && return
  runuser -u redis -- redis-server --bind 127.0.0.1 --port 6379 --daemonize yes --dir /var/lib/redis \
    --save '' --maxmemory 128mb --maxmemory-policy volatile-lru >/dev/null || exit 1
}

start_rabbit() {
  # 配置要在第一次运行任何 rabbitmq 命令之前写好：它们会顺带启动 epmd，默认监听所有网卡
  if [ ! -f /etc/rabbitmq/rabbitmq.conf ]; then
    printf 'listeners.tcp.local = 127.0.0.1:5672\n' > /etc/rabbitmq/rabbitmq.conf
    printf '[{kernel, [{inet_dist_use_interface, {127,0,0,1}}]}].\n' > /etc/rabbitmq/advanced.config
    printf 'NODENAME=rabbit@localhost\nexport ERL_EPMD_ADDRESS=127.0.0.1\n' > /etc/rabbitmq/rabbitmq-env.conf
  fi
  rabbitmqctl -q status >/dev/null 2>&1 && return
  rabbitmqctl -q start_app >/dev/null 2>&1 && return      # 进程还在、只是应用停了，再启动一个进程是起不来的
  ERL_EPMD_ADDRESS=127.0.0.1 rabbitmq-server -detached >/dev/null 2>&1
  for _ in $(seq 60); do rabbitmqctl -q await_startup --timeout 5 >/dev/null 2>&1 && break; sleep 0.5; done
  rabbitmqctl -q status >/dev/null 2>&1 || { echo "RabbitMQ 没有启动成功，看 /var/log/rabbitmq/"; exit 1; }
  rabbitmqctl -q list_vhosts | grep -qx test ||
    { rabbitmqctl -q add_vhost test && rabbitmqctl -q set_permissions -p test guest '.*' '.*' '.*'; }
}

start_deps() { start_mysql; start_redis; start_rabbit; }

launch() {   # launch 名字 命令...
  local name=$1; shift
  alive "$name" && { echo "$name 已经在运行"; return; }
  nohup "$@" >> "run/$name.log" 2>&1 < /dev/null &
  echo $! > "run/$name.pid"
}

stop() {
  alive "$1" || { echo "$1 没有在运行"; rm -f "run/$1.pid"; return; }
  local pid; pid=$(cat "run/$1.pid")
  kill "$pid"
  for _ in $(seq 100); do kill -0 "$pid" 2>/dev/null || break; sleep 0.3; done
  if kill -0 "$pid" 2>/dev/null; then echo "$1 还没退出（进程 $pid）"; else rm -f "run/$1.pid"; echo "$1 已停止"; fi
}

start_server() {   # start_server 端口
  mkdir -p run/data
  # 两份平台各排各的队，每份最多 4 张图，加起来还是不到 1 秒
  PORT=$1 SEED_FILE=run/seed.json DATA_DIR=$PWD/run/data PREDICT_REPLICAS=${PREDICT_REPLICAS:-1} PREDICT_MAX_IMAGES=${PREDICT_MAX_IMAGES:-4} launch "server-$1" java -Xmx384m -jar server/target/gpu-task-server.jar
  for _ in $(seq 120); do ready "$1" && return; alive "server-$1" || break; sleep 0.3; done
  echo "平台 $1 没有启动成功，看 run/server-$1.log"; exit 1
}

start_worker() {
  local urls; urls=$(for p in $PORTS; do printf ',http://127.0.0.1:%s' "$p"; done)
  mkdir -p run/data/raw
  SERVER_URL=${urls:1} LOG_DIR=run/task-logs DATA_DIR=$PWD/run/data launch worker "$PY" worker/worker.py
}

load_env() { set -a; . run/.env; set +a; }

case "$1" in
  deps) start_deps ;;
  test)
    start_deps; load_env
    "$PY" -m unittest discover -s worker/tests || exit 1
    "$TASK_PYTHON" -m unittest discover -s search/tests || exit 1
    "$TASK_PYTHON" -m unittest discover -s pipeline/tests || exit 1
    "$TASK_PYTHON" -m unittest discover -s predict/tests || exit 1
    export DB_URL="jdbc:mysql://127.0.0.1:3306/gpu_task_test?$DB" MQ_URL=amqp://127.0.0.1:5672/test \
      REDIS_URL=redis://127.0.0.1:6379/1 TASK_LLM_KEY=
    cd server && mvn -q -B clean package ;;
  start)
    start_deps; load_env
    for p in $PORTS; do start_server "$p" || exit 1; done
    start_worker
    echo "已启动：$(for p in $PORTS; do printf 'http://127.0.0.1:%s  ' "$p"; done)" ;;
  stop) stop worker; for p in $PORTS; do stop "server-$p"; done ;;
  server) load_env; start_server "$2" ;;
  worker) load_env; start_worker ;;
  status)
    for n in $(for p in $PORTS; do echo "server-$p"; done) worker; do
      if alive "$n"; then echo "$n 运行中"; else echo "$n 没有在运行"; fi
    done
    mysqladmin ping 2>/dev/null || echo "mysql 没有在运行"
    echo "redis $(redis-cli -h 127.0.0.1 ping 2>&1)"
    rabbitmqctl -q list_queues name messages consumers 2>/dev/null || echo "rabbitmq 没有在运行" ;;
  *) echo "用法：$0 deps | test | start | stop | status"; exit 1 ;;
esac
