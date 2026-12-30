#!/usr/bin/env bash
# =====================================================================
# HunterCore 数据采集与分析系统 —— 单机一键部署主脚本
#
# 用途：在裸机 Ubuntu 22.04 LTS 上完成全部部署流程（13 步，幂等可续跑）：
#       1 系统初始化 → 2 安装 Docker → 3 准备目录 → 4 生成配置（.env/Nginx）
#       → 5 生成 Kafka 证书 → 6 构建镜像 → 7 启动中间件 → 8 初始化数据库
#       → 9 初始化 Kafka Topic → 10 初始化 MinIO Bucket → 11 启动业务服务
#       → 12 全栈健康检查 → 13 输出部署摘要
#
# 用法：
#   sudo bash scripts/install.sh [选项]
#
# 参数：
#   --help            显示本帮助
#   --skip-docker     跳过 Docker 安装（已装 24.0+ 时使用；仍校验版本与 compose 插件）
#   --skip-build      跳过镜像构建（镜像已存在且版本一致时使用）
#   --env <file>      指定 .env 路径（默认 ${APP_DIR}/.env，即 /opt/hunter-core/.env）
#   --ip <address>    指定 SERVER_IP（默认自动探测 hostname -I 首个地址；写入 .env 与证书 SAN）
#   --step <n>        从第 n 步开始**续跑到底**（1-13）——不是“只跑第 n 步”
#   --only-step <n>   **只跑**第 n 步（1-13）就收尾退出（与 --step 互斥；不构建镜像、不启动服务、不体检）
#   -y, --yes         非交互模式：跳过所有确认
#
# 示例：
#   sudo bash /opt/hunter-core/scripts/install.sh                 # 全流程交互式部署
#   sudo bash /opt/hunter-core/scripts/install.sh -y              # 全流程非交互（CI/自动化）
#   sudo bash /opt/hunter-core/scripts/install.sh --step 6 -y     # 镜像已改，从构建续跑
#   sudo bash /opt/hunter-core/scripts/install.sh --only-step 3 -y   # 只重做目录/属主校正
#   sudo bash /opt/hunter-core/scripts/install.sh --skip-docker --skip-build -y
#
# 关键路径（docs/01-部署概述与环境要求.md §1.2/§5）：
#   应用根目录 /opt/hunter-core（本脚本父目录：APP_DIR）
#   数据根目录 /data、日志 /var/log/hunter-core-install.log、部署日志 /var/log/hunter-core/deploy/
#
# 依赖：common.sh（同目录）、gen-passwords.sh、gen-kafka-certs.sh、init-db.sh、
#       init-kafka.sh、init-minio.sh、health-check.sh、${APP_DIR}/docker-compose.yml
#
# 日期：2026-09-19  |  目标系统：Ubuntu 22.04 LTS (bash 5.x) / Docker Engine 24.0+
# =====================================================================
set -euo pipefail

# shellcheck disable=SC2154  # 运行期变量（POSTGRES_USER/POSTGRES_DB/REDIS_PASSWORD/SERVER_IP/KAFKA_* 等）由 ${APP_DIR}/.env 经 load_env 注入，shellcheck 无法静态推断

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=./common.sh
. "${SCRIPT_DIR}/common.sh"

# ---------------------------------------------------------------------
# 部署期参数（仅控制本脚本行为；运行期配置一律来自 .env）
# ---------------------------------------------------------------------
TOTAL_STEPS=13
ASSUME_YES=0
SKIP_DOCKER=0
SKIP_BUILD=0
START_STEP=1
STOP_STEP="$TOTAL_STEPS"   # 上界：默认跑到底；--only-step 把它收紧为同一个步号
ONLY_STEP=0                # >0 表示 --only-step 传入的步号
STEP_GIVEN=0               # 是否显式传了 --step（与 --only-step 互斥）
ONLY_GIVEN=0               # 是否显式传了 --only-step
OPT_IP=""
ENV_FILE_ARG=""
DEPLOY_LOG_DIR="${LOG_DIR}/deploy"   # 部署日志目录（docs/01 §5：deploy/build.log）
BUILD_LOG="${DEPLOY_LOG_DIR}/build.log"
LIMITS_MARKER="# ---- HunterCore 部署要求（install.sh step_1；来源：docs/01 §3.1/§3.3）----"
UFW_RULES=(
  "22/tcp:SSH"
  "80/tcp:web-portal (Nginx)"
  "8080/tcp:api-gateway"
  "9000/tcp:MinIO S3 API"
  # G-07：MinIO Console 不再对外（仅 127.0.0.1:9001，SSH 隧道访问），不检查/不开放 9001
  "9093/tcp:Kafka SASL_SSL (vehicle)"
  # V1.21.13：车端 REST mTLS 入口（web-portal nginx 8443）；与 9093 同属车端可达端口，不做 IP 过滤，
  # 设备面由 api-gateway 侧 mTLS 证书重验 + vehicle_id==CN 强校验把关（非白名单/异 CA 一律 1001）。
  "8443/tcp:vehicle REST mTLS (presign/complete)"
  "1935/tcp:SRS RTMP"
  "8000/udp:SRS WebRTC"
)
STEP_DESCRIPTIONS=(
  "系统初始化（apt/时区/主机名/hunter 用户/内核参数/关闭 swap/ufw）"
  "安装 Docker Engine 24.0+ 与 Compose v2 插件"
  "准备数据与应用目录（/data、APP_DIR、/var/log/hunter-core）"
  "生成配置（.env 随机口令、Nginx 配置）"
  "生成 Kafka SASL_SSL 证书（CA/broker/client/JKS）"
  "构建业务服务镜像（docker compose build --parallel）"
  "启动中间件（PostgreSQL/TimescaleDB/Redis/ZooKeeper/Kafka/MinIO/SRS）"
  "初始化数据库（schema/timescaledb/初始数据）"
  "初始化 Kafka 内部 Topic（7 个平台 Topic + 7 个死信，契约分区与保留时间）"
  "初始化 MinIO Bucket（7 个）与生命周期规则"
  "启动业务服务（采集/分析/Flink/场景/OTA/远程操控/网关/前端）"
  "全栈健康检查（容器/HTTP/DB/Redis/Kafka/MinIO/资源）"
  "输出部署摘要与后续操作指引"
)

# =====================================================================
# 帮助与参数解析
# =====================================================================
usage() {
  cat <<'EOF'
HunterCore 单机一键部署脚本

用途：
  在 Ubuntu 22.04 LTS 裸机上按 13 个步骤完成 HunterCore 全栈部署
  （中间件 + 7 个微服务 + Flink + 前端），每步幂等，失败可指定 --step 续跑。

用法：
  sudo bash scripts/install.sh [选项]

参数：
  --help            显示本帮助并退出
  --skip-docker     跳过 Docker 安装（已安装 24.0+ 时；仍校验版本与 compose v2 插件）
  --skip-build      跳过镜像构建（复用现有 hunter/* 镜像）
  --env <file>      指定 .env 文件路径（默认 /opt/hunter-core/.env）
  --ip <address>    指定 SERVER_IP（默认自动探测；影响 Kafka 9093 advertised 与证书 SAN）
  --step <n>        从第 n 步开始**续跑到底**（1-13）——不是“只跑第 n 步”
  --only-step <n>   **只跑**第 n 步（1-13）就收尾退出（与 --step 互斥；不会构建镜像/启动服务/全栈体检）
  -y, --yes         非交互模式（自动确认）。⚠ 终端里粘贴命令时忘了 -y，脚本会停在确认环
                    并回显“未执行任何步骤”——那就是一个步骤也没做，别误读成“已修好”

示例：
  sudo bash scripts/install.sh                      # 交互式全流程
  sudo bash scripts/install.sh -y --ip 192.168.1.10
  sudo bash scripts/install.sh --step 7 -y          # 中间件启动失败修复后续跑
  sudo bash scripts/install.sh --only-step 3 -y     # 只重做目录/属主校正（不跑其余任何一步）
  sudo bash scripts/install.sh --step 3 --skip-build -y   # 校属主并续跑整链（不重建镜像⇒一般不 recreate flink 容器）
  sudo bash scripts/install.sh --skip-docker --skip-build -y

部署后：
  前端 http://<SERVER_IP>/    API 网关 http://<SERVER_IP>:8080
  继续执行：sudo bash scripts/health-check.sh（健康检查，⚠ 必须 sudo：.env 权限 600）、sudo bash scripts/daily-check.sh（日常巡检）

日志：/var/log/hunter-core-install.log（完整输出）、/var/log/hunter-core/deploy/build.log（构建日志）
EOF
}

parse_args() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --help | -h)
        usage
        exit 0
        ;;
      --skip-docker)
        SKIP_DOCKER=1
        shift
        ;;
      --skip-build)
        SKIP_BUILD=1
        shift
        ;;
      --env)
        [ $# -ge 2 ] || die "--env 需要一个文件路径参数"
        ENV_FILE_ARG="$2"
        shift 2
        ;;
      --ip)
        [ $# -ge 2 ] || die "--ip 需要一个 IP 地址参数"
        OPT_IP="$2"
        shift 2
        ;;
      --step)
        [ $# -ge 2 ] || die "--step 需要一个步骤号（1-${TOTAL_STEPS}）"
        START_STEP="$2"
        STEP_GIVEN=1
        shift 2
        ;;
      --only-step)
        [ $# -ge 2 ] || die "--only-step 需要一个步骤号（1-${TOTAL_STEPS}）"
        ONLY_STEP="$2"
        ONLY_GIVEN=1
        shift 2
        ;;
      -y | --yes)
        ASSUME_YES=1
        shift
        ;;
      *)
        log_error "未知参数：$1"
        usage >&2
        exit 2
        ;;
    esac
  done
  if [ "$STEP_GIVEN" -eq 1 ] && [ "$ONLY_GIVEN" -eq 1 ]; then
    die "--step 与 --only-step 互斥：前者从第 N 步续跑到底，后者只跑第 N 步（收到 --step ${START_STEP} --only-step ${ONLY_STEP}）"
  fi
  case "$START_STEP" in
    '' | *[!0-9]*) die "--step 必须为 1-${TOTAL_STEPS} 的整数（收到：${START_STEP}）" ;;
  esac
  if [ "$START_STEP" -lt 1 ] || [ "$START_STEP" -gt "$TOTAL_STEPS" ]; then
    die "--step 取值范围为 1-${TOTAL_STEPS}（收到：${START_STEP}）"
  fi
  if [ "$ONLY_GIVEN" -eq 1 ]; then
    case "$ONLY_STEP" in
      '' | *[!0-9]*) die "--only-step 必须为 1-${TOTAL_STEPS} 的整数（收到：${ONLY_STEP}）" ;;
    esac
    if [ "$ONLY_STEP" -lt 1 ] || [ "$ONLY_STEP" -gt "$TOTAL_STEPS" ]; then
      die "--only-step 取值范围为 1-${TOTAL_STEPS}（收到：${ONLY_STEP}）"
    fi
    START_STEP="$ONLY_STEP"
    STOP_STEP="$ONLY_STEP"
    log_info "--only-step ${ONLY_STEP}：只执行第 ${ONLY_STEP} 步，其余步骤全部跳过（不构建镜像、不启动服务、不做全栈体检）"
  fi
  if [ -n "$ENV_FILE_ARG" ]; then
    HUNTER_ENV_FILE="$ENV_FILE_ARG"
    export HUNTER_ENV_FILE
  fi
  if [ "$ASSUME_YES" -eq 1 ]; then
    log_info "已启用非交互模式（-y）：跳过所有确认"
  fi
}

# =====================================================================
# 预检查（操作系统 / 端口 / 磁盘 / 资源档位）
# =====================================================================
check_os() {
  local os_id="" os_version="" os_codename=""
  if [ -r /etc/os-release ]; then
    # shellcheck source=/dev/null
    . /etc/os-release
    os_id="${ID:-}"
    os_version="${VERSION_ID:-}"
    os_codename="${VERSION_CODENAME:-}"
  fi
  if [ "$os_id" = "ubuntu" ] && [ "$os_version" = "22.04" ]; then
    log_success "操作系统检查通过：Ubuntu 22.04 LTS (${os_codename:-jammy})"
    return 0
  fi
  log_warn "本部署包面向 Ubuntu 22.04 LTS，当前为 ${os_id:-unknown} ${os_version:-unknown}"
  log_warn "非 22.04 系统可继续，但 apt 源（jammy）、内核参数与 Docker 仓库地址可能需人工调整（docs/01 §1.2）"
  return 0
}

# 对外端口占用检查：占用即视为前置条件不满足（docs/01 §3.3 端口清单）
# 例外：端口由本项目容器（hunter-*）自身发布时放行，保证重复部署 / --step 续跑可用
port_owned_by_project() {
  local port="$1" owners
  owners="$(docker ps --format '{{.Names}}\t{{.Ports}}' 2>/dev/null |
    awk -v p=":${port}->" 'index($0, p) > 0 {print $1}')"
  if [ -n "$owners" ]; then
    printf '%s' "$(printf '%s' "$owners" | tr '\n' ',' | sed 's/,$//')"
    return 0
  fi
  # V1.21.11：SRS host 网络模式下宿主直绑的 1935/8000 等端口不在 docker ps 的 PORTS 列，
  #   上面识别不到 → 续跑被误报「非本项目进程占用」（V1.21.10 切 host 模式的新缺口）
  port_owned_by_host_mode_srs "$port" && return 0
  return 1
}

# host 模式 SRS 端口归属豁免（判据与 common.sh hc_foreign_srs_pids 同源：按 cgroup 区分容器进程）：
#   hunter-srs 存在且 NetworkMode=host，且该端口监听进程的 /proc/<pid>/cgroup 含其容器 ID → 视为本项目占用。
port_owned_by_host_mode_srs() {
  local port="$1" cid nm pid
  cid="$(docker inspect -f '{{.Id}}' hunter-srs 2>/dev/null)" || return 1
  [ -n "$cid" ] || return 1
  nm="$(docker inspect -f '{{.HostConfig.NetworkMode}}' hunter-srs 2>/dev/null)"
  [ "$nm" = "host" ] || return 1
  pid="$(ss -Hltnp "sport = :${port}" 2>/dev/null | grep -oE 'pid=[0-9]+' | head -1 | cut -d= -f2)"
  if [ -z "$pid" ]; then
    pid="$(ss -Hlunp "sport = :${port}" 2>/dev/null | grep -oE 'pid=[0-9]+' | head -1 | cut -d= -f2)"
  fi
  [ -n "$pid" ] || return 1
  grep -q "$cid" "/proc/${pid}/cgroup" 2>/dev/null || return 1
  printf 'hunter-srs（host 网络模式）'
  return 0
}

check_public_ports() {
  local failures=0 item port_spec desc proto port owner_note port_detail
  log_info "检查对外端口占用（被占用则终止部署；本项目容器占用视为通过）"
  for item in "${UFW_RULES[@]}"; do
    port_spec="${item%%:*}"
    desc="${item#*:}"
    port="${port_spec%%/*}"
    proto="${port_spec#*/}"
    port_detail=""
    if [ "$proto" = "tcp" ]; then
      # quiet 模式：占用明细只拿回不打印——下面还有“本项目容器占用”这一层豁免，
      #   先打 ERROR 会把一次正常续跑刷成假故障（V1.19.17 实录）
      if port_detail="$(check_port "$port" quiet)"; then
        log_success "端口可用：${port}/tcp（${desc}）"
        continue
      fi
    elif command_exists ss && ss -Hlun "sport = :${port}" 2>/dev/null | grep -q .; then
      : # UDP 已被占用，进入下方的项目容器豁免判断
    else
      log_success "端口可用：${port}/udp（${desc}）"
      continue
    fi
    # 端口已被占用：若为本项目容器发布端口（重复部署/续跑场景）则放行
    if owner_note="$(port_owned_by_project "$port")"; then
      log_info "端口 ${port} 由本项目容器占用（${owner_note}），视为通过（重复部署/续跑场景）"
      continue
    fi
    log_error "端口 ${port}/${proto} 已被非本项目进程占用（${desc}）${port_detail:+：${port_detail}}"
    failures=1
  done
  if [ "$failures" -ne 0 ]; then
    log_error "对外端口检查未通过：请先释放端口（ss -ltnp / ss -lunp）或调整 .env 中的端口变量后重试"
    return 1
  fi
  return 0
}

# 宿主机第二 SRS 实例硬闸（V1.21.6）：1935 端口预检看不出这类冲突——本项目容器已占着 1935 时，
# 端口检查直接豁免通过；而“另一个非容器化的 srs 进程”可以与容器并存（它绑不上 1935 就绑别的，
# 或先于容器绑上），结果是车端推到 A、浏览器从 B 拉 → 视频永远黑屏，而所有探针都是 PASS。
# ⚠ 本闸仍保留，但判据口径已修正（V1.21.7 实机）：192.168.31.35 上它 PASS，恰好证伪了“双实例”假设——
#   宿主机 `ps` 里那个 `./objs/srs` 是容器主进程（Docker 共享宿主 PID 视图），不是第二实例。
#   判据必须按 cgroup 区分（hc_foreign_srs_pids 已如此），不能看 cmdline。
check_single_srs_instance() {
  local pids pid cmd
  if ! declare -F hc_foreign_srs_pids >/dev/null 2>&1; then
    log_warn "scripts/common.sh 未同步（缺 hc_foreign_srs_pids）：跳过宿主机 SRS 第二实例检查"
    return 0
  fi
  pids="$(hc_foreign_srs_pids 2>/dev/null | tr '\n' ' ' | sed -E 's/[[:space:]]+/ /g; s/^ //; s/ $//')"
  if [ -z "$pids" ]; then
    log_success "SRS 实例唯一性：宿主机无非容器化 srs 进程"
    return 0
  fi
  log_error "宿主机存在非容器化的 SRS 进程（与 compose 的 hunter-srs 并存）：PID=${pids}"
  for pid in $pids; do
    cmd="$(tr '\0' ' ' < "/proc/${pid}/cmdline" 2>/dev/null || printf '<已退出>')"
    log_error "  ${pid}: ${cmd}"
  done
  log_error "危害：车端 RTMP 与浏览器 WHEP 可能落在不同实例上——推流方 TCP ESTAB、容器探针 healthy，拉流方永远 502。"
  log_error "定案（不要只凭 ss，也不要只凭 ps）：curl -sL http://127.0.0.1:9090/api/v1/streams —— 看容器身上有没有那条流（⚠ 必须带 -L，否则 SRS 302 后只回 Redirect to）"
  log_error "  已用 iptables DNAT 发布时（userland-proxy=false），宿主机那份仍会显示在 LISTEN 却拿不到外部流量；仅凭 ss 结果就 kill 会误判。"
  log_error "修复（确认该进程不是其它业务在用后停掉，再重建容器使其重新绑上 1935）："
  log_error "  sudo kill ${pids}"
  log_error "  cd ${APP_DIR} && sudo docker compose -f infra/deploy/docker-compose.yml --project-directory . up -d --force-recreate srs"
  log_error "  sudo ss -ltnp 'sport = :1935'   # 旁证：监听者应为 docker-proxy / dockerd（取决于 userland-proxy），而非 ./objs/srs"
  return 1
}

preflight() {
  log_info "===== 预检查（root / 操作系统 / 端口 / 磁盘 / 资源档位）====="
  check_root || exit 1
  check_os || exit 1

  # .env 若已存在则先加载；首次部署时尚不存在，使用内置默认端口做检查
  local env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  if [ -f "$env_file" ]; then
    load_env "$env_file" || log_warn "加载 ${env_file} 失败：端口检查将使用内置默认值"
  else
    log_info ".env 尚未生成（首次部署）：端口检查使用内置默认值（80/8080/9000/9001/9093/1935/8000udp）"
  fi

  check_public_ports || exit 1
  check_single_srs_instance || exit 1
  check_disk_space "$DATA_DIR" 50 || exit 1

  # /data 独立挂载与资源档位提示（docs/01 §2.1：/data 必须 SSD；低于最低档须降配）
  if mountpoint -q "$DATA_DIR" 2>/dev/null; then
    log_success "${DATA_DIR} 已独立挂载（建议 SSD/NVMe + ext4 noatime，docs/01 §2.1）"
  else
    log_warn "${DATA_DIR} 不是独立挂载点：建议单独挂载 SSD，否则入库延迟 ≤1s、写入 ≥10000 点/秒可能不达标"
  fi
  if [ "$(nproc)" -lt 8 ]; then
    log_warn "CPU 核数 $(nproc) < 8：低于最低配置档（docs/01 §2.1），需下调 Flink 并行度与副本数"
  fi
  local mem_gb
  mem_gb="$(awk '/MemTotal/ {printf "%d", $2/1048576}' /proc/meminfo)"
  if [ "$mem_gb" -lt 32 ]; then
    log_warn "内存 ${mem_gb}GB < 32GB：低于最低配置档（docs/01 §2.1）"
  fi
  if [ "$(swapon --show --noheadings 2>/dev/null | wc -l)" -gt 0 ]; then
    log_warn "当前 swap 处于启用状态；step_1 将关闭 swap（Kafka/PostgreSQL 延迟稳定性要求，docs/01 §3.1）"
  fi
  log_success "预检查通过"
}

show_plan() {
  local n idx desc flag
  printf '\n%s\n' "================= 部署计划（共 ${TOTAL_STEPS} 步）================="
  for n in $(seq 1 "$TOTAL_STEPS"); do
    idx=$((n - 1))
    desc="${STEP_DESCRIPTIONS[$idx]}"
    flag=""
    # 跳过标记按本次实际执行区间 [START_STEP, STOP_STEP] 生成：--step 只收紧下界，--only-step 同时收紧上下界
    if [ "$n" -lt "$START_STEP" ]; then
      flag=" [跳过：起点 Step ${START_STEP}]"
    elif [ "$n" -gt "$STOP_STEP" ]; then
      flag=" [跳过：终点 Step ${STOP_STEP}]"
    fi
    if [ "$n" -eq 2 ] && [ "$SKIP_DOCKER" -eq 1 ]; then
      flag=" [跳过：--skip-docker]"
    fi
    if [ "$n" -eq 6 ] && [ "$SKIP_BUILD" -eq 1 ]; then
      flag=" [跳过：--skip-build]"
    fi
    printf '  Step %2d/%d  %s%s\n' "$n" "$TOTAL_STEPS" "$desc" "$flag"
  done
  printf '%s\n' "=================================================================="
  log_info "应用根目录：${APP_DIR}（脚本目录：${SCRIPT_DIR}）"
  log_info "数据根目录：${DATA_DIR}（本次部署要求可用空间 ≥50GB）"
  log_info "部署日志：${LOG_FILE}；构建日志：${BUILD_LOG}"
  log_warn "部署将修改系统配置（apt 源/时区/主机名/内核参数/swap/ufw）并创建、重启 Docker 容器"
  if [ "$ONLY_GIVEN" -eq 1 ]; then
    # 单步模式：明确告知“只跑一步”，避免用户把 --only-step 3 的输出去对照全流程判据
    log_warn "--only-step ${ONLY_STEP}：本次**只执行 Step ${ONLY_STEP}**，其余 ${TOTAL_STEPS} 步全部跳过 ⇒ 不构建镜像、不启动/重启服务、不做全栈体检"
  elif [ "$START_STEP" -gt 1 ]; then
    # `--step N` 的语义是“从 N 跑到 13”，不是“只跑 N”：续跑会重建镜像（Step 6）并 recreate 容器（Step 11），
    #   flink-jm/flink-tm 一重建，standalone（无 HA）下已提交的作业全部丢失⇒ 巡检 ⑭ 会报 RUNNING=0。
    #   V1.19.17 实录：本意只是“重跑 Step 3 验证属主自愈”，实际跑了一次全栈部署。
    log_warn "--step ${START_STEP} = 从第 ${START_STEP} 步**续跑到底**（直至 Step ${TOTAL_STEPS}），不是只跑这一步；只跑一步请用 --only-step"
    if [ "$START_STEP" -le 11 ]; then
      log_warn "  后续含 Step 6（构建镜像）与 Step 11（启动服务）：镜像变化会 recreate flink-jm/flink-tm ⇒ **已提交的 Flink 作业会丢**（无 HA），跑完需重新提交；只想校目录属主请用 --only-step 3，或 --step 3 --skip-build"
    fi
  fi
  if ! confirm "确认开始部署？"; then
    log_info "用户取消部署：未执行任何步骤（非交互请加 -y；用 --help 查看可用参数）"
    exit 0
  fi
}

# =====================================================================
# 通用辅助（apt / 内核参数 / 目录属主）
# =====================================================================
# apt-get update：300s 超时 + 3 次重试（镜像源抖动是整机部署失败的常见原因）
apt_update_with_retry() {
  local attempt rc=0
  export DEBIAN_FRONTEND=noninteractive
  for attempt in 1 2 3; do
    rc=0
    timeout 300 apt-get -o Acquire::Retries=3 update -qq || rc=$?
    if [ "$rc" -eq 0 ]; then
      log_success "apt-get update 成功（第 ${attempt} 次尝试）"
      return 0
    fi
    if [ "$rc" -eq 124 ]; then
      log_warn "apt-get update 超时（第 ${attempt}/3 次，300s）：请检查网络出口与镜像源"
    else
      log_warn "apt-get update 失败（第 ${attempt}/3 次，退出码 ${rc}）"
    fi
    sleep 5
  done
  log_error "apt-get update 连续 3 次失败"
  log_error "排查建议：① 检查 /etc/apt/sources.list 与 DNS（cat /etc/resolv.conf）；② curl -I https://archive.ubuntu.com 测试出网；③ 代理需配置 /etc/apt/apt.conf.d/proxy.conf"
  return 1
}

# 安装基础工具包（幂等：apt 自动跳过已安装项）
apt_install_basics() {
  local -a pkgs=(
    apt-transport-https ca-certificates curl gnupg gpg lsb-release
    jq unzip zip tar gzip rsync htop net-tools dnsutils iproute2 lsof
    cron tzdata openssl ufw ca-certificates-java openjdk-17-jre-headless
  )
  if DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "${pkgs[@]}"; then
    log_success "基础工具包安装完成（${#pkgs[@]} 个，已安装项自动跳过）"
    return 0
  fi
  log_error "基础工具包安装失败：请检查磁盘空间（df -h）与 apt 源可用性"
  return 1
}

# set_sysctl_conf_key <key> <value>：写入 /etc/sysctl.conf（按 key 幂等，已存在则跳过）
set_sysctl_conf_key() {
  local key="$1" value="$2"
  if grep -qE "^[[:space:]]*${key}[[:space:]]*=" /etc/sysctl.conf; then
    log_info "/etc/sysctl.conf 已包含 ${key}，跳过（幂等）"
    return 0
  fi
  printf '%s=%s\n' "$key" "$value" >>/etc/sysctl.conf
  log_success "已写入 ${key}=${value} 到 /etc/sysctl.conf"
}

# ensure_dir <dir> <owner> <mode>：创建目录并校正属主/权限（幂等，用于宿主机自有目录）
# ⚠ 本函数常在 `"$@" || rc=$?`（run_step）的上下文里执行——那种上下文会**关掉 set -e**，
#   所以每条命令都得自己看退出码。V1.19.17 实录：`chown: 无效的组: "9999:9999…` 已经失败，
#   下一行却照打 `[SUCCESS] 已设置属主：/data/flink → 9999:9999` ⇒ **自愈路径假成功**（属主没改）。
ensure_dir() {
  local dir="$1" owner="$2" mode="$3" name_ids="" num_ids=""
  case "$owner" in
    *[!A-Za-z0-9_.:-]*)
      log_error "ensure_dir 属主参数非法（多半是被命令替换污染：函数内日志写到了 stdout）：$(printf '%q' "$owner") → ${dir}"
      return 1
      ;;
  esac
  if ! install -d -m "$mode" "$dir"; then
    log_error "创建目录失败：${dir}（mode=${mode}）"
    return 1
  fi
  # 属主比对走两套口径：owner 传符号名（root:root）时 %U:%G 才相等，传数字（9999:9999）时 %u:%g 才相等。
  #   只比一套会让符号名永远“不符”⇒ 每次续跑都无谓 chown 一遍（实录里 srs/backups 恒打 SUCCESS）。
  if ! name_ids="$(stat -c '%U:%G' "$dir")" || ! num_ids="$(stat -c '%u:%g' "$dir")"; then
    log_error "读取属主失败：${dir}"
    return 1
  fi
  if [ "$name_ids" != "$owner" ] && [ "$num_ids" != "$owner" ]; then
    if ! chown -R "$owner" "$dir"; then
      log_error "设置属主失败：${dir} → ${owner}（当前 ${num_ids}）。本步必须失败——否则容器起来后建不了目录（如 /data/flink 的检查点目录）而且日志里看不出来"
      return 1
    fi
    log_success "已设置属主：${dir} → ${owner}"
  fi
  if ! chmod "$mode" "$dir"; then
    log_error "设置权限失败：${dir}（mode=${mode}）"
    return 1
  fi
  return 0
}

# ensure_data_dir <dir> <owner> <mode>：仅用于「容器自管理属主」的数据目录（PG/Timescale/Redis/Kafka/ZK/MinIO）。
#   · 目录为空：按给定属主/权限初始化（随后容器 entrypoint 仍会按镜像内 uid 校正）；
#   · 目录非空：绝不从宿主机强制 chown/chmod。
# 原因：容器运行 uid 依基础镜像而异——Alpine 版 timescale 的 postgres=uid 70、Debian 版 postgres=999、
#   bitnami=1001。对已运行的数据目录强制改属主会与进程 uid 不一致，导致新建后端/checkpoint 读取
#   数据文件报 "Permission denied"（pg_filenode.map、pg_control、pg_logical/snapshots），甚至 PANIC。
ensure_data_dir() {
  local dir="$1" owner="$2" mode="$3"
  if [ -d "$dir" ] && [ -n "$(ls -A "$dir" 2>/dev/null)" ]; then
    log_info "数据目录非空，属主交由容器内部管理，跳过 host 侧 chown/chmod：${dir}"
    return 0
  fi
  install -d -m "$mode" "$dir" || { log_error "创建数据目录失败：${dir}（mode=${mode}）"; return 1; }
  chown "$owner" "$dir" || { log_error "初始化数据目录属主失败：${dir} → ${owner}（只有空目录才会走到这一步，设不上就是真坏了）"; return 1; }
  log_success "初始化数据目录属主/权限：${dir} → ${owner} ${mode}"
}

# flink_container_owner：输出容器内 flink 运行用户的 uid:gid（Flink 数据目录的属主必须与之一致）。
#   优先从本地镜像探测（基座升级后 UID 可能漂移），镜像尚未构建/不可用时退回 9999:9999
#   （flink 官方镜像内置 flink 用户，与 infra/k8s/flink/0*.yaml 的 runAsUser/fsGroup 同值；
#   两处一致性由 scripts/verify_infra.py 强制）。显式覆盖：FLINK_DATA_OWNER=uid:gid
# ⚠ 调用形如 `$(flink_container_owner)` ⇒ **stdout 只准写那一个 uid:gid，日志必须 >&2**。
#   V1.19.17 实录：函数内那行日志走了 stdout，返回值变成
#   `9999:9999[时间戳] [INFO] flink 容器运行用户（已从镜像 hunter-flink/jobs:2.1.1 探测）：9999:9999`
#   （`printf` 无行尾换行，日志直接拼在后面）⇒ chown 解析不出 user:group，报
#   `chown: 无效的组: "…"`（引号里回显的就是被污染的实参）；参数解析先于任何 chown 调用，
#   所以**整条中止、一个字节都没改**，而当时的 ensure_dir 不查退出码 ⇒ 下一行照报 SUCCESS。
#   这条静态判据已进 verify_infra 第 19 项（被命令替换捕获的函数不得往 stdout 打日志）。
flink_container_owner() {
  local override="${FLINK_DATA_OWNER:-}" image="${FLINK_JOB_IMAGE:-hunter-flink/jobs:2.1.1}" out uid gid
  if [ -n "$override" ]; then
    case "$override" in
      *[!A-Za-z0-9_.:-]*)
        log_warn "FLINK_DATA_OWNER 取值非法（$(printf '%q' "$override")），忽略并改用探测值" >&2 ;;
      *)
        printf '%s' "$override"
        return 0 ;;
    esac
  fi
  if command -v docker >/dev/null 2>&1 && docker image inspect "$image" >/dev/null 2>&1; then
    out="$(docker run --rm --entrypoint id "$image" 2>/dev/null || true)"
    uid="$(printf '%s' "$out" | sed -n 's/^uid=\([0-9][0-9]*\).*/\1/p')"
    gid="$(printf '%s' "$out" | sed -n 's/.*gid=\([0-9][0-9]*\).*/\1/p')"
    if [ -n "$uid" ] && [ -n "$gid" ]; then
      printf '%s:%s' "$uid" "$gid"
      log_info "flink 容器运行用户（已从镜像 ${image} 探测）：${uid}:${gid}" >&2
      return 0
    fi
    log_warn "无法从镜像 ${image} 解析 flink 用户 uid/gid（输出：${out:-<空>}），退回默认 9999:9999" >&2
  fi
  printf '9999:9999'
}

# =====================================================================
# Step 1：系统初始化
# =====================================================================
step_1_system_init() {
  # 1.1 apt update（超时 + 重试）
  apt_update_with_retry || return 1

  # 1.2 基础工具包
  apt_install_basics || return 1

  # 1.3 时区 Asia/Shanghai（宿主机与全部容器一致，docs/01 §1.2）
  local tz_now
  tz_now="$(timedatectl show -p Timezone --value 2>/dev/null || true)"
  if [ "$tz_now" = "Asia/Shanghai" ]; then
    log_info "时区已为 Asia/Shanghai，跳过（幂等）"
  else
    timedatectl set-timezone Asia/Shanghai || {
      log_error "设置时区失败：请确认 systemd-timedated 可用（systemctl status systemd-timedated）"
      return 1
    }
    log_success "时区已设置为 Asia/Shanghai（原值：${tz_now:-unknown}）"
  fi

  # 1.4 主机名 hunter-core-server（docs/01 §6）
  local host_now
  host_now="$(hostname)"
  if [ "$host_now" = "hunter-core-server" ]; then
    log_info "主机名已为 hunter-core-server，跳过（幂等）"
  else
    hostnamectl set-hostname hunter-core-server || {
      log_error "设置主机名失败"
      return 1
    }
    log_success "主机名已设置为 hunter-core-server（原值：${host_now}）"
  fi
  if ! grep -qE "^127\.0\.1\.1[[:space:]]+hunter-core-server" /etc/hosts; then
    printf '127.0.1.1\thunter-core-server\n' >>/etc/hosts
    log_success "已在 /etc/hosts 补充 127.0.1.1 hunter-core-server（避免主机名解析延迟）"
  fi

  # 1.5 创建服务运行用户 hunter（UID 1001，与 Kafka/MinIO 容器属主一致）
  if id -u hunter >/dev/null 2>&1; then
    log_info "用户 hunter 已存在（UID $(id -u hunter)），跳过创建（幂等）"
  else
    useradd --create-home --uid 1001 --shell /bin/bash hunter || {
      log_error "创建用户 hunter（UID 1001）失败：请确认 UID 1001 未被占用（getent passwd 1001）"
      return 1
    }
    log_success "已创建用户 hunter（UID 1001）"
  fi
  if getent group docker >/dev/null 2>&1; then
    usermod -aG docker hunter && log_success "已将 hunter 加入 docker 组"
  else
    log_info "docker 组尚未存在（Docker 未安装）：step_2 安装后会自动加入"
  fi

  # 1.6 文件句柄/进程数上限（幂等：按标记行判断）
  if grep -qF "$LIMITS_MARKER" /etc/security/limits.conf; then
    log_info "/etc/security/limits.conf 已包含 HunterCore 配置，跳过（幂等）"
  else
    {
      printf '\n%s\n' "$LIMITS_MARKER"
      printf 'hunter\tsoft\tnofile\t65536\n'
      printf 'hunter\thard\tnofile\t65536\n'
      printf 'hunter\tsoft\tnproc\t65536\n'
      printf 'hunter\thard\tnproc\t65536\n'
      printf '*\tsoft\tnofile\t65536\n'
      printf '*\thard\tnofile\t65536\n'
    } >>/etc/security/limits.conf
    log_success "已写入 /etc/security/limits.conf（nofile/nproc = 65536）"
  fi

  # 1.7 内核参数（Kafka/PostgreSQL/Redis 稳定性关键项）
  set_sysctl_conf_key "vm.max_map_count" "262144"
  set_sysctl_conf_key "net.core.somaxconn" "32768"
  set_sysctl_conf_key "vm.swappiness" "10"
  sysctl --system >/dev/null || {
    log_error "sysctl --system 应用失败：请检查 /etc/sysctl.conf 语法"
    return 1
  }
  log_success "内核参数已应用（max_map_count=$(sysctl -n vm.max_map_count) somaxconn=$(sysctl -n net.core.somaxconn) swappiness=$(sysctl -n vm.swappiness)）"

  # 1.8 关闭 swap（Kafka/PostgreSQL 延迟稳定性；docs/01 §3.1 要求 Swap=0B）
  if [ "$(swapon --show --noheadings 2>/dev/null | wc -l)" -gt 0 ]; then
    swapoff -a || {
      log_error "swapoff -a 失败：请检查是否有进程占用 swap（smem -t / free -h）"
      return 1
    }
    log_success "已关闭 swap"
  else
    log_info "swap 已关闭，跳过（幂等）"
  fi
  if grep -Eq '^[^#].*[[:space:]]swap[[:space:]]' /etc/fstab; then
    cp -a /etc/fstab "/etc/fstab.hunter.bak.$(date +%Y%m%d%H%M%S)"
    sed -i -E 's|^([^#].*[[:space:]]swap[[:space:]].*)$|# [HunterCore 已禁用 swap] \1|' /etc/fstab
    log_success "已注释 /etc/fstab 中的 swap 行（原文件已备份为 /etc/fstab.hunter.bak.*）"
  else
    log_info "/etc/fstab 无未注释的 swap 行，跳过（幂等）"
  fi

  # 1.9 ufw 防火墙（规则幂等：重复 allow 不会报错；docker 发布端口会绕过 ufw）
  local rule port_spec comment
  for rule in "${UFW_RULES[@]}"; do
    port_spec="${rule%%:*}"
    comment="${rule#*:}"
    if ufw allow "$port_spec" comment "$comment" >/dev/null 2>&1; then
      log_info "ufw 规则已确保：${port_spec}（${comment}）"
    else
      log_warn "ufw 规则添加失败：${port_spec}（${comment}），请手工执行 ufw allow ${port_spec}"
    fi
  done
  if ufw status 2>/dev/null | grep -q "Status: active"; then
    log_info "ufw 已处于启用状态，规则已同步（幂等）"
  else
    ufw default deny incoming >/dev/null 2>&1 || log_warn "设置 ufw 默认入向策略失败（可忽略）"
    ufw default allow outgoing >/dev/null 2>&1 || log_warn "设置 ufw 默认出向策略失败（可忽略）"
    ufw --force enable >/dev/null 2>&1 || {
      log_error "ufw 启用失败：请检查 systemctl status ufw 与内核模块（nf_tables/iptable_filter）"
      return 1
    }
    log_success "ufw 已启用（默认拒绝入向 / 允许出向）"
  fi
  log_warn "注意：Docker 发布端口会绕过 ufw；'仅内网' 端口（5432/5433/6379/9092/8081-8085/8088）依赖 compose 绑定 127.0.0.1（docs/01 §3.4）"
  # V1.21.10：SRS host 网络模式下 9090 直接绑定宿主 0.0.0.0，nginx 容器经 bridge 网关(172.28.0.1)访问，
  # 需放行 Docker 子网到 9090 的 INPUT（否则 /rtc/ 反代超时）。
  ufw allow from 172.28.0.0/16 to any port 9090 proto tcp comment 'SRS HTTP-API from docker bridge' >/dev/null 2>&1 || \
    log_warn "ufw 规则添加失败：172.28.0.0/16 → 9090/tcp，请手工执行"

  log_success "系统初始化完成（apt/时区/主机名/hunter 用户/内核参数/swap/ufw）"
}

# =====================================================================
# Step 2：安装 Docker Engine 24.0+ 与 Compose v2 插件
# =====================================================================
# 通过官方 apt 源安装（禁止 snap；docs/01 §3.2）
install_docker_engine() {
  local arch codename source_line
  log_info "卸载系统自带旧版本（docker.io/docker-engine/podman-docker 等）"
  apt-get remove -y docker docker-engine docker.io containerd runc podman-docker >/dev/null 2>&1 ||
    log_warn "旧版本卸载返回非 0（通常表示本就未安装），继续"

  install -m 0755 -d /etc/apt/keyrings
  if [ -s /etc/apt/keyrings/docker.gpg ]; then
    log_info "Docker GPG key 已存在，跳过导入（幂等）"
  else
    if ! curl -fsSL https://download.docker.com/linux/ubuntu/gpg |
      gpg --dearmor -o /etc/apt/keyrings/docker.gpg; then
      log_error "Docker GPG key 下载/导入失败"
      log_error "排查建议：① curl -I https://download.docker.com/linux/ubuntu/gpg 测试可达性；② 企业代理需 export https_proxy=http://<proxy>:<port> 后重试"
      rm -f /etc/apt/keyrings/docker.gpg
      return 1
    fi
    chmod a+r /etc/apt/keyrings/docker.gpg
    log_success "已导入 Docker GPG key：/etc/apt/keyrings/docker.gpg"
  fi

  arch="$(dpkg --print-architecture)"
  # 从 /etc/os-release 解析发行版代号（不 source 外部文件，避免 shellcheck SC1091 与副作用）
  codename="$(awk -F= '/^VERSION_CODENAME=/{gsub(/"/, "", $2); print $2}' /etc/os-release 2>/dev/null | head -n1)"
  if [ -z "$codename" ]; then
    codename="jammy"
    log_warn "无法解析 VERSION_CODENAME，Docker apt 源回退使用 jammy（Ubuntu 22.04 代号）"
  fi
  source_line="deb [arch=${arch} signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu ${codename} stable"
  if grep -qF "$source_line" /etc/apt/sources.list.d/docker.list 2>/dev/null; then
    log_info "Docker apt 源已配置，跳过（幂等）"
  else
    printf '%s\n' "$source_line" >/etc/apt/sources.list.d/docker.list
    log_success "已写入 Docker apt 源：${source_line}"
  fi

  apt_update_with_retry || return 1
  if ! DEBIAN_FRONTEND=noninteractive apt-get install -y \
    docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin; then
    log_error "Docker 安装失败：请检查 apt 源可用性与磁盘空间"
    return 1
  fi
  log_success "Docker Engine 与 Compose v2 插件安装完成"
}

# 写入 /etc/docker/daemon.json（优先顺序：部署包 config/ → 仓库 infra/deploy/config/ → 内置默认）
write_daemon_json() {
  local src="" tmp
  # 检查顺序：APP_DIR/config/ > APP_DIR/infra/deploy/config/ > 内置默认
  local candidate1="${APP_DIR}/config/daemon.json"
  local candidate2="${APP_DIR}/infra/deploy/config/daemon.json"
  if [ -f "$candidate1" ]; then
    src="$candidate1"
    log_info "使用部署包配置：${src}"
  elif [ -f "$candidate2" ]; then
    src="$candidate2"
    log_info "使用仓库配置：${src}（可复制至 ${candidate1} 添加国内镜像）"
  fi
  tmp="$(mktemp)"
  if [ -n "$src" ]; then
    cp "$src" "$tmp"
  else
    cat >"$tmp" <<'JSON'
{
  "data-root": "/var/lib/docker",
  "storage-driver": "overlay2",
  "exec-opts": ["native.cgroupdriver=systemd"],
  "iptables": true,
  "live-restore": true,
  "no-new-privileges": true,
  "userland-proxy": false,
  "log-driver": "json-file",
  "log-opts": { "max-size": "100m", "max-file": "5" },
  "default-ulimits": { "nofile": { "Name": "nofile", "Hard": 65536, "Soft": 65536 } },
  "max-concurrent-downloads": 6,
  "max-concurrent-uploads": 6,
  "registry-mirrors": [],
  "features": { "buildkit": true }
}
JSON
    log_warn "未找到自定义 daemon.json（已检查 ${APP_DIR}/config/ 和 ${APP_DIR}/infra/deploy/config/），已写入内置默认配置（国内镜像加速请创建 ${APP_DIR}/config/daemon.json 并在 registry-mirrors 中填入加速器地址）"
  fi
  if command_exists jq && ! jq -e . <"$tmp" >/dev/null 2>&1; then
    rm -f "$tmp"
    log_error "daemon.json 不是合法 JSON，拒绝写入（请检查 ${src:-内置默认生成物}）"
    return 1
  fi
  if [ -f /etc/docker/daemon.json ] && cmp -s "$tmp" /etc/docker/daemon.json; then
    log_info "/etc/docker/daemon.json 内容未变化，跳过写入与重启（幂等）"
    rm -f "$tmp"
    return 0
  fi
  install -m 0644 -o root -g root "$tmp" /etc/docker/daemon.json
  rm -f "$tmp"
  systemctl restart docker || {
    log_error "/etc/docker/daemon.json 已更新但 Docker 重启失败：systemctl status docker"
    return 1
  }
  log_success "已写入 /etc/docker/daemon.json（json-file 100MB×5 / overlay2 / live-restore）并重启 Docker"
}

# 创建自定义 bridge 网络 hunter-net（docs/01 §1.2：172.28.0.0/16）
ensure_hunter_net() {
  if docker network inspect hunter-net >/dev/null 2>&1; then
    log_info "Docker 网络 hunter-net 已存在，跳过创建（幂等）"
    return 0
  fi
  if docker network create --driver bridge --subnet 172.28.0.0/16 hunter-net >/dev/null; then
    log_success "已创建 Docker 网络 hunter-net（172.28.0.0/16）"
    return 0
  fi
  log_error "创建 Docker 网络 hunter-net 失败：请检查 172.28.0.0/16 是否与其他网络冲突（docker network ls / ip route）"
  return 1
}

# ensure_docker_daemon_running：确保 dockerd 已启动且 API socket 可达（幂等）
#   背景（两类典型故障）：
#     A. apt 显示“已是最新版”或 snap→apt 迁移后，docker.service 从未启动；
#        write_daemon_json 命中“内容未变化跳过重启”时也不会拉起。
#     B. docker.socket 显示 active 但 /run/docker.sock 文件被删（如 snap remove 清理所致）：
#        dockerd 持有旧 fd 成为无法接受连接的僵尸进程，此时 systemctl enable --now docker 是空操作，
#        必须 restart 才能让 systemd 重新落盘 socket 文件并让 dockerd 重新绑定。
#   若不在此显式探测 docker info，故障会推迟到 ensure_hunter_net 才暴露，且报为误导性的“网络创建失败”。
ensure_docker_daemon_running() {
  docker info >/dev/null 2>&1 && return 0

  # 阶段 1：处理未启动（enable --now 幂等拉起 socket + service）
  log_info "Docker API 不可达，尝试启动（docker.socket + docker.service）..."
  systemctl enable --now docker.socket >/dev/null 2>&1 || true
  systemctl reset-failed docker >/dev/null 2>&1 || true
  systemctl enable --now docker >/dev/null 2>&1 ||
    log_warn "systemctl enable --now docker 返回非 0（非 systemd 环境可忽略，继续探测）"
  if wait_for "docker info >/dev/null 2>&1" "Docker 守护进程（/var/run/docker.sock）" 15 2; then
    return 0
  fi

  # 阶段 2：处理僵尸 daemon（unit 显示 active 但 socket 文件缺失/ fd 失效）：强制重启重建
  log_warn "dockerd 进程存在但 API 仍不可达（可能为 socket 文件被删的僵尸 daemon），重启 docker.socket + docker.service ..."
  systemctl restart docker.socket docker.service >/dev/null 2>&1 ||
    log_warn "systemctl restart docker.socket docker.service 返回非 0，继续探测"
  if wait_for "docker info >/dev/null 2>&1" "Docker 守护进程（重启后，/var/run/docker.sock）" 20 2; then
    return 0
  fi

  log_error "Docker 守护进程无法连接：/var/run/docker.sock 不可用，docker CLI 连不上 daemon"
  log_error "请执行以下命令查看失败原因："
  log_error "  systemctl status docker docker.socket --no-pager"
  log_error "  journalctl -u docker -n 50 --no-pager"
  log_error "  ls -l /run/docker.sock"
  log_error "常见原因：① snap 版残留未清（snap remove docker 后需确认 apt 单元已 enable）；② 单元被 mask（systemctl unmask docker docker.socket）；③ /etc/docker/daemon.json 非法或 data-root 冲突"
  return 1
}

step_2_install_docker() {
  local docker_version="" compose_version=""
  if command_exists docker; then
    docker_version="$(docker --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -n1 || true)"
  fi

  # snap Docker 检测：snap 版 dockerd 读取 /var/snap/docker/current/config/daemon.json
  # 不读 /etc/docker/daemon.json，导致 registry-mirrors 和日志轮转配置均无法生效
  if [ -n "$docker_version" ] && [ "$SKIP_DOCKER" -ne 1 ]; then
    local _docker_root
    _docker_root="$(docker info --format '{{.DockerRootDir}}' 2>/dev/null || echo)"
    if [[ "$_docker_root" == /var/snap/docker* ]]; then
      log_warn "检测到 snap 安装的 Docker（data-root=${_docker_root}）：不支持本部署方案"
      log_warn "原因：snap 版 dockerd 读取 /var/snap/docker/*/config/daemon.json，写入 /etc/docker/daemon.json 的镜像加速器配置无效"
      if [ "$ASSUME_YES" -eq 1 ]; then
        log_info "非交互模式（-y）：自动移除 snap Docker 并切换至 apt 版本..."
      else
        printf '[确认] 移除 snap Docker 并安装官方 apt 版本？(y/N): '
        read -r _ans
        [[ "$_ans" =~ ^[Yy]$ ]] || { log_error "取消：请手动执行 sudo snap remove docker 后重跑 Step 2"; return 1; }
      fi
      snap remove docker >/dev/null 2>&1 || { log_error "snap remove docker 失败：请手动执行 sudo snap remove docker"; return 1; }
      docker_version=""  # 清空版本号，强制走 apt 安装路径
      log_success "已移除 snap Docker，继续 apt 安装..."
    fi
  fi
  if [ "$SKIP_DOCKER" -eq 1 ]; then
    log_info "已按 --skip-docker 跳过 Docker 安装步骤"
    if [ -z "$docker_version" ]; then
      log_error "--skip-docker 已指定，但系统中未检测到 docker 命令"
      log_error "请先安装 Docker 24.0+ 与 compose v2 插件，或去掉 --skip-docker 重新执行"
      return 1
    fi
    log_success "复用已安装 Docker：v${docker_version}"
  elif [ -n "$docker_version" ] && version_ge "$docker_version" "24.0"; then
    log_info "Docker 已安装（v${docker_version} ≥ 24.0），跳过安装（幂等）"
  else
    if [ -n "$docker_version" ]; then
      log_warn "检测到 Docker v${docker_version} 低于 24.0，将执行 apt 源安装/升级"
    fi
    install_docker_engine || return 1
    docker_version="$(docker --version | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -n1)"
  fi

  # compose v2 插件校验（编排强依赖 docker compose；禁止 docker-compose v1）
  if docker compose version >/dev/null 2>&1; then
    compose_version="$(docker compose version --short 2>/dev/null || docker compose version | grep -oE 'v?[0-9]+\.[0-9]+\.[0-9]+' | head -n1)"
    log_success "Docker Compose v2 可用：${compose_version}"
  else
    log_warn "未检测到 docker compose v2 插件，尝试安装 docker-compose-plugin"
    DEBIAN_FRONTEND=noninteractive apt-get install -y docker-compose-plugin || {
      log_error "docker compose v2 插件安装失败：请检查 apt 源（/etc/apt/sources.list.d/docker.list）"
      return 1
    }
    if ! docker compose version >/dev/null 2>&1; then
      log_error "docker compose 仍不可用：请确认未安装 v1 版 docker-compose 造成命令冲突"
      return 1
    fi
    log_success "docker compose v2 插件安装完成"
  fi

  if id -u hunter >/dev/null 2>&1; then
    usermod -aG docker hunter || log_warn "将 hunter 加入 docker 组失败（不阻塞部署）"
  fi

  # 先写入 daemon.json（含镜像加速器/日志轮转）再启动守护进程，避免用旧配置起 daemon 后反复重启
  write_daemon_json || return 1
  # 国内镜像加速器检查（警告不阻断）
  if command_exists jq; then
    local _mirrors
    _mirrors="$(jq -r '.["registry-mirrors"] // [] | length' /etc/docker/daemon.json 2>/dev/null || echo 0)"
    if [ "${_mirrors:-0}" = "0" ]; then
      log_warn "registry-mirrors 未配置（当前直连 Docker Hub）：中国大陆地区部署请提前在 ${APP_DIR}/config/daemon.json 中填入国内加速器地址，否则 Step 6/7 可能因镜像拉取超时而失败"
    fi
  fi

  # 关键：显式确认 dockerd 已启动且 API 可达（替代旧版 `|| true` 吞错）；失败即中断并给出 journalctl 排查指引
  ensure_docker_daemon_running || return 1

  ensure_hunter_net || return 1
  log_success "Docker 就绪：$(docker --version)"
}

# =====================================================================
# Step 3：准备数据目录与应用目录
# =====================================================================
step_3_prepare_dirs() {
  local d
  log_info "创建 ${DATA_DIR} 子目录（docs/01 §5 目录结构）"
  for d in postgresql timescale kafka zookeeper redis minio srs flink backups; do
    if [ -d "${DATA_DIR}/${d}" ]; then
      log_info "目录已存在，跳过：${DATA_DIR}/${d}"
    else
      install -d -m 0755 "${DATA_DIR}/${d}"
      log_success "已创建：${DATA_DIR}/${d}"
    fi
  done

  log_info "创建应用目录 ${APP_DIR}/{config,scripts,certs,sql,nginx}"
  for d in config scripts certs sql nginx nginx/logs; do
    install -d -m 0755 "${APP_DIR}/${d}"
  done
  log_info "创建宿主机日志目录 ${LOG_DIR}/{deploy,backups,check}"
  for d in deploy backups check; do
    install -d -m 0755 "${LOG_DIR}/${d}"
  done

  # 数据目录属主交由容器内部管理（uid 依镜像而异：Alpine timescale 的 postgres=70、bitnami=1001、redis=999）
  #   非空目录绝不全量 chown，避免与运行中进程 uid 冲突导致数据库 Permission denied/PANIC
  ensure_data_dir "${DATA_DIR}/postgresql" "999:999" "0700" || return 1
  ensure_data_dir "${DATA_DIR}/timescale" "999:999" "0700" || return 1
  ensure_data_dir "${DATA_DIR}/redis" "999:999" "0755" || return 1
  ensure_data_dir "${DATA_DIR}/kafka" "1001:1001" "0755" || return 1
  ensure_data_dir "${DATA_DIR}/zookeeper" "1001:1001" "0755" || return 1
  ensure_data_dir "${DATA_DIR}/minio" "1001:1001" "0755" || return 1
  ensure_dir "${DATA_DIR}/srs" "root:root" "0755" || return 1
  # Flink 数据目录（V1.19.16）：compose 把本目录 bind 成容器内 /opt/flink/data，而 JM/TM 以**非 root**
  #   的 flink 用户运行——曾按 root:root 预建，在「从未真正做过检查点」的时期看不出问题；
  #   一旦开启周期性检查点就建不了目录：`Failed to create directory for shared state:
  #   file:/opt/flink/data/checkpoints/<job>/shared` ⇒ 三个作业全部提交失败（实录）。因此属主必须
  #   是容器内运行用户（与 K8s 侧 runAsUser/fsGroup 同值）；ensure_dir 对已存在但属主不符的目录会
  #   递归修正，所以存量环境重跑 Step 3 即可自愈。⚠ 重跑请配 `--skip-build`：`--step 3` 是从第 3 步
  #   **续跑到底**，Step 6 会重建镜像、Step 11 会 recreate flink-jm/flink-tm ⇒ 已提交的作业全丢（V1.19.17 实录）。
  ensure_dir "${DATA_DIR}/flink" "$(flink_container_owner)" "0755" || return 1
  ensure_dir "${DATA_DIR}/backups" "root:root" "0755" || return 1

  # 业务服务本地 Kafka 磁盘缓冲目录：容器以非 root uid 10001（appuser）运行，bind 源必须由宿主预建并 chown 10001；
  # 否则目录缺失时 Docker 会以 root 自动创建，导致 LocalDiskBuffer.mkdir 报 PermissionDenied 启动失败。
  log_info "创建业务服务 Kafka 缓冲目录（属主 10001:10001，供非 root 容器写入）"
  # 以下每一项都是“设不上就必然留下隐性坏环境”的前提，所以逐个 `|| return 1`：
  #   `run_step` 用 `"$@" || rc=$?` 调步函数，那个上下文会**关掉 set -e**——不显式接返值就一路跑到底。
  for d in api-gateway data-collector data-analytics ota-service remote-control scene-service vehicle-service ingest-platform; do
    ensure_dir "${DATA_DIR}/kafka-buffer/${d}" "10001:10001" "0755" || return 1
  done
  # vehicle-service 专有：每车客户端证书输出目录（gid 10001 可写；契约 x-hunter-cert-policy.storage_layout）
  ensure_dir "${DATA_DIR}/vehicle-certs" "10001:10001" "0750" || return 1
  ensure_dir "${APP_DIR}/config" "root:root" "0755" || return 1
  ensure_dir "${APP_DIR}/scripts" "root:root" "0755" || return 1
  ensure_dir "${APP_DIR}/certs" "root:root" "0755" || return 1
  ensure_dir "${APP_DIR}/sql" "root:root" "0755" || return 1
  ensure_dir "${APP_DIR}/nginx" "root:root" "0755" || return 1

  log_success "目录准备完成（数据目录属主由容器管理，空目录初始化：PG/Timescale/Redis=999:999，Kafka/ZK/MinIO=1001:1001，flink=容器内运行用户（探测值，默认 9999:9999）；srs/backups 及 APP_DIR 子目录=root:root）"
}

# =====================================================================
# Step 4：生成配置（.env 随机口令 + Nginx 配置）
# =====================================================================
PASSWORDS_FILE="${APP_DIR}/passwords.txt"

# REQUIRED_SECRET_VARS：部署必需口令/密钥（缺失或空值时自动追加 CHANGE_ME_* 占位，再交 gen-passwords.sh 填充）
# 与 infra/deploy/.env.example 中 CHANGE_ME_* 条目保持同步
REQUIRED_SECRET_VARS=(
  KAFKA_SSL_PASSWORD
  KAFKA_SASL_PASSWORD
  KAFKA_SASL_VEHICLE_PASSWORD
  POSTGRES_PASSWORD
  REDIS_PASSWORD
  MINIO_ROOT_PASSWORD
  MINIO_ACCESS_KEY
  MINIO_SECRET_KEY
  JWT_SECRET_KEY
  GATEWAY_HMAC_SECRET
  ADMIN_PASSWORD
)

# ensure_required_secret_vars <env_file>：检测并补全缺失或空值的必需口令变量
# 返回 0 = 全部正常（无需调用 gen-passwords.sh）；返回 1 = 已追加/重置占位（需要 gen-passwords.sh 填充）
ensure_required_secret_vars() {
  local env_file="$1" var val need_fix=0
  for var in "${REQUIRED_SECRET_VARS[@]}"; do
    if ! grep -qE "^${var}=" "$env_file"; then
      # 变量完全不存在：追加 CHANGE_ME_* 占位
      printf '%s=CHANGE_ME_%s\n' "$var" "$var" >>"$env_file"
      log_warn "必需口令变量 ${var} 在 .env 中不存在，已追加 CHANGE_ME_* 占位（将由 gen-passwords.sh 生成随机值）"
      need_fix=1
    else
      # 变量存在：检查值是否为空（去除行尾注释后）
      val="$(grep -E "^${var}=" "$env_file" | head -n1 | sed -E 's/^[^=]+=//' | sed -E 's/[[:space:]]*#.*$//' | tr -d '[:space:]')"
      if [ -z "$val" ]; then
        # 值为空：重置为 CHANGE_ME_* 占位
        sed -i -E "s|^(${var}=)[^#]*(#.*)?\$|\1CHANGE_ME_${var} \2|" "$env_file"
        log_warn "必需口令变量 ${var} 值为空，已重置为 CHANGE_ME_* 占位（将由 gen-passwords.sh 生成随机值）"
        need_fix=1
      fi
    fi
  done
  return "$need_fix"
}

# REQUIRED_CONFIG_VARS：部署必需的非口令配置变量（格式 VAR=default_value）
# 变量缺失或值为空时直接填充默认值（与 infra/deploy/.env.example 对齐）；CORS_ORIGINS 特殊处理
REQUIRED_CONFIG_VARS=(
  "VERSION=0.1.0"
  "KAFKA_SASL_USER=hunter-client"
  "KAFKA_SASL_VEHICLE_USER=hunter-vehicle"
  "KAFKA_INTERNAL_SECURITY_PROTOCOL=SASL_PLAINTEXT"
  "MINIO_ROOT_USER=hunter-admin"
  "POSTGRES_USER=hunter"
  "POSTGRES_DB=hunter_core"
)

# ensure_required_config_vars <env_file>：补全缺失或空值的必需非口令配置变量
# 返回 0 = 全部正常（无需 gen-passwords.sh）；返回 1 = CORS_ORIGINS 被设为占位符（需 gen-passwords.sh 处理）
ensure_required_config_vars() {
  local env_file="$1" kv var val default need_gen=0
  for kv in "${REQUIRED_CONFIG_VARS[@]}"; do
    var="${kv%%=*}"
    default="${kv#*=}"
    if ! grep -qE "^${var}=" "$env_file"; then
      printf '%s=%s\n' "$var" "$default" >>"$env_file"
      log_info "必需配置变量 ${var} 在 .env 中不存在，已填充默认值：${default}"
    else
      val="$(grep -E "^${var}=" "$env_file" | head -n1 | sed -E 's/^[^=]+=//' | sed -E 's/[[:space:]]*#.*$//' | tr -d '[:space:]')"
      if [ -z "$val" ]; then
        sed -i -E "s|^(${var}=)[^#]*(#.*)?\$|\1${default} \2|" "$env_file"
        log_info "必需配置变量 ${var} 值为空，已填充默认值：${default}"
      fi
    fi
  done
  # CORS_ORIGINS：缺失/空值时设为 CHANGE_ME_* 占位（gen-passwords.sh 将根据 SERVER_IP 替换为 http://<SERVER_IP>）
  local cors_val=""
  if grep -qE '^CORS_ORIGINS=' "$env_file"; then
    cors_val="$(grep -E '^CORS_ORIGINS=' "$env_file" | head -n1 | sed -E 's/^[^=]+=//' | sed -E 's/[[:space:]]*#.*$//' | tr -d '[:space:]')"
  fi
  if [ -z "$cors_val" ]; then
    if grep -qE '^CORS_ORIGINS=' "$env_file"; then
      sed -i -E 's|^(CORS_ORIGINS=)[^#]*(#.*)?$|\1CHANGE_ME_FRONTEND_ORIGIN \2|' "$env_file"
    else
      printf 'CORS_ORIGINS=CHANGE_ME_FRONTEND_ORIGIN\n' >>"$env_file"
    fi
    log_info "CORS_ORIGINS 缺失或为空，已设为 CHANGE_ME_* 占位（将由 gen-passwords.sh 更新为 http://<SERVER_IP>）"
    need_gen=1
  fi
  return "$need_gen"
}

# set_env_var_value <file> <VAR> <value>：就地替换 .env 中变量值（保留行尾注释，幂等）
set_env_var_value() {
  local file="$1" var="$2" value="$3"
  if ! grep -qE "^${var}=" "$file"; then
    printf '%s=%s\n' "$var" "$value" >>"$file"
    log_info "已追加变量：${var}"
    return 0
  fi
  sed -i -E "s|^(${var}=)[^#]*(#.*)?\$|\1${value} \2|" "$file"
  log_success "已更新 ${var}=${value}（保留行尾注释）"
}

# ensure_passwords_file <env_file>：口令清单（权限 600）；已存在则仅校正权限（幂等）
ensure_passwords_file() {
  local env_file="$1"
  if [ -f "$PASSWORDS_FILE" ]; then
    chmod 600 "$PASSWORDS_FILE"
    log_info "口令清单已存在：${PASSWORDS_FILE}（权限 600，幂等）"
    return 0
  fi
  log_warn "未找到口令清单，从 ${env_file} 提取敏感项生成"
  install -m 0600 /dev/null "$PASSWORDS_FILE"
  {
    printf '# HunterCore 部署口令清单（生成时间：%s）\n' "$(date '+%Y-%m-%d %H:%M:%S')"
    printf '# ⚠ 敏感文件：权限 600；禁止提交仓库、截图或外发\n'
    printf '# 应用根目录：%s\n\n' "$APP_DIR"
    grep -E '^[A-Z0-9_]*(PASSWORD|SECRET|ACCESS_KEY)=' "$env_file" || true
  } >>"$PASSWORDS_FILE"
  chmod 600 "$PASSWORDS_FILE"
  log_success "已生成口令清单：${PASSWORDS_FILE}（权限 600）"
}

# generate_env_inline <env_file>：gen-passwords.sh 缺失时的内置回退（等价语义，保持幂等）
generate_env_inline() {
  local env_file="$1" server_ip var new_value
  install -m 0600 /dev/null "$PASSWORDS_FILE"
  server_ip="${OPT_IP:-$(hc_detect_server_ip)}"
  log_info "使用内置逻辑生成口令（SERVER_IP=${server_ip}）"
  # 1) 替换所有值为 CHANGE_ME_* 的变量（口令/密钥；SERVER_IP 用真实 IP，CORS_ORIGINS 用前端来源）
  while IFS= read -r var; do
    case "$var" in
      SERVER_IP) new_value="$server_ip" ;;
      CORS_ORIGINS) new_value="http://${server_ip}" ;;
      *) new_value="$(hc_rand_hex 24)" ;;
    esac
    sed -i -E "s|^(${var}=)CHANGE_ME_[A-Za-z0-9_]*|\1${new_value}|" "$env_file"
    log_success "已生成 ${var}"
  done < <(grep -oE '^[A-Za-z0-9_]+=CHANGE_ME_[A-Za-z0-9_]*' "$env_file" | cut -d= -f1)
  # 2) 值中内嵌 CHANGE_ME_SERVER_IP 的变量（RC_PUBLIC_WS_BASE_URL / RC_STUN_URLS）
  sed -i "s|CHANGE_ME_SERVER_IP|${server_ip}|g" "$env_file"
  {
    printf '# HunterCore 部署口令清单（生成时间：%s）\n' "$(date '+%Y-%m-%d %H:%M:%S')"
    printf '# ⚠ 敏感文件：权限 600；禁止提交仓库、截图或外发\n'
    printf 'SERVER_IP=%s\n\n' "$server_ip"
    grep -E '^[A-Z0-9_]*(PASSWORD|SECRET|ACCESS_KEY)=' "$env_file" || true
  } >>"$PASSWORDS_FILE"
  chmod 600 "$PASSWORDS_FILE"
  log_success "口令已生成并保存到 ${PASSWORDS_FILE}（权限 600）"
}

# upgrade_nginx_rtc_upstream <file>：把旧渲染副本的「静态 /rtc/ 上游」就地升级为运行期解析
# 背景（V1.21.7 实机）：nginx 对 proxy_pass http://srs:9090 只在加载配置时解析一次域名；
#   而改 candidate 的唯一路径是 up -d --force-recreate srs（单文件 bind，restart 不重挂），
#   重建后 srs 换容器 IP → hunter-web 仍连旧 IP → 浏览器 WHEP 始终 502，只能再 restart hunter-web。
# 幂等：已是变量写法直接返回 0；文件形态不认识（运维改过）只告警不覆盖；改写后未达预期则回滚。
upgrade_nginx_rtc_upstream() {
  local file="$1" backup="$1.bak-v1217"
  grep -qE '^[[:space:]]*set[[:space:]]+\$srs_upstream' "$file" && return 0
  if ! grep -qE '^[[:space:]]*proxy_pass[[:space:]]+http://srs:9090;[[:space:]]*$' "$file"; then
    if grep -q 'location /rtc/' "$file"; then
      log_warn "${file} 的 /rtc/ 上游形态不认识（可能被手工改写）：不自动升级"
      log_warn "  若 srs 重建后 WHEP 报 502，请手工改为 set \$srs_upstream + proxy_pass \$srs_upstream\$request_uri（参照仓库 infra/deploy/config/nginx.conf）"
    fi
    return 0
  fi
  cp -a "$file" "$backup"
  sed -i -E 's|^([[:space:]]*)proxy_pass[[:space:]]+http://srs:9090;[[:space:]]*$|\1set $srs_upstream http://srs:9090;\n\1proxy_pass         $srs_upstream$request_uri;|' "$file"
  grep -qE '^[[:space:]]*resolver[[:space:]]' "$file" \
    || sed -i -E 's|^([[:space:]]*)upstream api_gateway[[:space:]]*\{|\1resolver 127.0.0.11 valid=10s ipv6=off;\n\n\1upstream api_gateway {|' "$file"
  if grep -qE '^[[:space:]]*set[[:space:]]+\$srs_upstream' "$file" \
    && ! grep -qE '^[[:space:]]*proxy_pass[[:space:]]+http://srs:9090;[[:space:]]*$' "$file"; then
    log_success "/rtc/ 上游已改为运行期解析（srs 重建后不再需要手工 restart hunter-web）；原副本备份：${backup}"
    log_warn "nginx.conf 是单文件 bind mount：需重建才生效——"
    log_warn "  sudo docker compose -f infra/deploy/docker-compose.yml --project-directory . up -d --force-recreate web-portal"
  else
    cp -a "$backup" "$file"
    log_warn "/rtc/ 上游自动升级未达预期，已回滚 ${file}（备份保留：${backup}）；请手工比对仓库版本"
  fi
  return 0
}

# sync_runtime_config <repo_src> <runtime_target> <desc> [normalize_sed]
# V1.21.10：把仓库 infra/deploy/config/* 同步到运行时副本 ${APP_DIR}/config/*。
# 背景（本次 502 真因）：容器挂载的是运行时副本（--project-directory . + 配置优先级 APP_DIR/config/ >
#   infra/deploy/config/），而旧版 ensure_nginx_conf/ensure_srs_conf 在副本已存在时只打“幂等”日志、
#   **从不回同步仓库** → git pull 改了 infra/deploy/config/ 对运行容器完全无效（nginx 仍用旧上游 → WHEP 502）。
# 行为：仓库源缺失→告警跳过；目标缺失→创建；目标存在且一致→幂等无操；目标存在但异→备份后覆盖并提示重启。
# normalize_sed（可选）：比较前对两侧都应用的 sed（用于忽略 srs.conf 的 candidate 部署期替换，避免每次误判差异）。
sync_runtime_config() {
  local src="$1" target="$2" desc="$3" norm_sed="${4:-}"
  if [ ! -f "$src" ]; then
    log_warn "仓库源缺失：${src}（跳过 ${desc} 同步；若运行容器报配置相关错误请核对仓库）"
    return 0
  fi
  local same=0
  if [ -f "$target" ]; then
    if [ -n "$norm_sed" ]; then
      cmp -s <(sed -E "$norm_sed" "$src") <(sed -E "$norm_sed" "$target") && same=1
    else
      cmp -s "$src" "$target" && same=1
    fi
  fi
  if [ "$same" -eq 1 ]; then
    log_info "${desc} 运行时副本与仓库一致（幂等，无需同步）"
    return 0
  fi
  if [ -f "$target" ]; then
    local backup="${target}.bak-$(date +%Y%m%d%H%M%S)"
    cp -a "$target" "$backup"
    install -m 0644 "$src" "$target"
    log_success "${desc} 运行时副本已从仓库更新：${target}（原副本已备份：${backup}）"
    log_warn "  ⚠ 单文件 bind mount：需重启/重建受影响容器才生效（nginx→docker restart hunter-web；srs→--force-recreate srs）"
  else
    install -m 0644 "$src" "$target"
    log_success "${desc} 运行时副本已从仓库创建：${src} → ${target}"
  fi
  return 0
}

# ensure_nginx_conf：确保 ${APP_DIR}/config/nginx.conf 就位（优先部署包，其次仓库 infra/deploy）
ensure_nginx_conf() {
  local target="${APP_DIR}/config/nginx.conf"
  local src="${APP_DIR}/infra/deploy/config/nginx.conf"
  # V1.21.10：无论目标是否存在，都先从仓库同步（修复旧版“已就位就永不更新”导致 nginx.conf 变更不生效）
  sync_runtime_config "$src" "$target" "Nginx 配置"
  if [ ! -f "$target" ]; then
    log_warn "未找到 Nginx 配置（期望 ${target}）：web-portal 容器将启动失败"
    log_warn "请从仓库 infra/deploy/config/nginx.conf 复制到 ${APP_DIR}/config/ 后重试"
    return 1
  fi
  chmod 644 "$target"
  # 兜底：仓库源缺失但运行副本仍是旧静态 /rtc/ 上游时，就地升级为运行期解析（V1.21.7）；
  #   仓库已为 V1.21.10 变量写法时本函数 grep 命中直接返回 0（空操作）。
  upgrade_nginx_rtc_upstream "$target"
  return 0
}

# ensure_srs_conf：确保 ${APP_DIR}/config/srs.conf 就位并把 rtc_server.candidate 对到可达 IP（compose 以文件方式挂载）
# 背景一：bind 源路径不存在时 Docker 会自动创建同名空目录，导致“目录挂载到文件”启动失败（Step 7 srs）
# 背景二（V1.21.6 实机）：旧实现只在文件里还留着 `$SERVER_IP` 占位符时才替换——**替换过一次就永不跟随**。
#   实机就卡在这：容器内 candidate 仍是部署当天的公网 IP，而浏览器/车端实际走局域网地址，
#   WHEP answer 里的 host candidate 浏览器根本连不到 → 即使流已推上 SRS、信令也 201，画面仍永远 0 fps。
#   现改为幂等对齐：占位符、旧 IP、手改过的值一律重写为期望值（$2 缺省回退 $1）。
# ⚠ 单文件 bind mount 换内容必须 --force-recreate（sed -i 产生新 inode，容器仍看旧 inode，
#   restart 不重挂）——与 nginx.conf 同一个坑（V1.21.4 实录），故本函数只在真改了时才提示重建。
ensure_srs_conf() {
  local target="${APP_DIR}/config/srs.conf"
  local server_ip="$1"
  local candidate_ip="${2:-$1}"
  local current="" conf_changed=0
  if [ -d "$target" ]; then
    log_error "${target} 是目录（多为 Docker 挂载源缺失时误创建的空目录），应为配置文件"
    if [ -z "$(ls -A "$target" 2>/dev/null)" ]; then
      rmdir "$target" && log_success "已清理空目录：${target}"
    else
      log_error "该目录非空，请人工确认后移除，再重跑 Step 4"
      return 1
    fi
  fi
  # V1.21.10：无论目标是否存在，都先从仓库同步（修复旧版“已就位就永不更新”导致 srs.conf 变更不生效）。
  # candidate 行是部署期替换（仓库为 $SERVER_IP 占位符、运行时为真实 IP），比较前用归一化 sed 抹去其值，
  #   避免每次因 candidate 不同而误判差异；同步后下方 candidate 对齐逻辑会把占位符重写为真实 IP。
  local src="${APP_DIR}/infra/deploy/config/srs.conf"
  sync_runtime_config "$src" "$target" "SRS 配置" 's|^([[:space:]]*candidate[[:space:]]+).*|\1|'
  if [ ! -f "$target" ]; then
    log_error "未找到 srs.conf 模板（期望 ${src}）：srs 容器将启动失败"
    log_error "请从仓库 infra/deploy/config/srs.conf 复制到 ${target} 后重试"
    return 1
  fi
  if [ -z "$candidate_ip" ]; then
    log_error "candidate 目标 IP 为空（SERVER_IP 与 SRS_CANDIDATE_IP 均未设置），无法写入 srs.conf"
    return 1
  fi
  # candidate 强制对齐：SRS 不展开环境变量，占位符/旧值都得改写
  current="$(grep -E '^[[:space:]]*candidate[[:space:]]' "$target" | head -n1 \
    | sed -E 's/^[[:space:]]*candidate[[:space:]]+//; s/;[[:space:]]*$//; s/[[:space:]]+$//')"
  if [ "$current" != "$candidate_ip" ]; then
    sed -i -E "s|^([[:space:]]*)candidate[[:space:]]+[^;]+;|\1candidate ${candidate_ip};|" "$target"
    conf_changed=1
    log_success "srs.conf candidate：${current:-<缺失>} → ${candidate_ip}（浏览器可达地址）"
    if [ -n "$current" ]; then
      log_warn "candidate 曾错为 ${current}：该地址浏览器连不到时，WebRTC 永远不出画（与“车端没推流”同现象）"
    fi
  else
    log_info "srs.conf candidate 已是 ${candidate_ip}（幂等）"
  fi
  # 占位符残留硬闸：$SERVER_IP 未替换会被 SRS 原样当字面量 candidate（不报错，静默错到永远）
  if grep -qF '$SERVER_IP' "$target"; then
    log_error "${target} 仍含 \$SERVER_IP 占位符（SRS 不展开环境变量，candidate 会是字面量）"
    return 1
  fi
  chmod 644 "$target"
  if [ "$conf_changed" -eq 1 ]; then
    log_warn "srs.conf 已变更：单文件 bind mount 需重建才生效（restart 不重挂）——"
    log_warn "  sudo docker compose -f infra/deploy/docker-compose.yml --project-directory . up -d --force-recreate srs"
  fi
  return 0
}

step_4_gen_config() {
  local env_file example server_ip
  env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  HUNTER_ENV_FILE="$env_file"
  export HUNTER_ENV_FILE

  # 4.1 .env.example：优先 ${APP_DIR}（服务器），回退仓库部署包（本地/开发机直跑）
  example="${APP_DIR}/.env.example"
  if [ ! -f "$example" ] && [ -f "${APP_DIR}/infra/deploy/.env.example" ]; then
    install -m 0644 "${APP_DIR}/infra/deploy/.env.example" "$example"
    hc_normalize_env_file "$example" || return 1
    log_success "已复制仓库模板：infra/deploy/.env.example → ${example}"
  fi

  # 4.2 .env 生成（幂等：已存在则仅补全缺失/空值配置变量和口令；CRLF 一律归一为 LF）
  if [ -f "$env_file" ]; then
    hc_normalize_env_file "$env_file" || return 1
    # 补全缺失/空值的非口令配置变量（直接填默认值；CORS_ORIGINS 设为占位符由 gen-passwords.sh 处理）
    local _need_gen=0
    ensure_required_config_vars "$env_file" || _need_gen=1
    # 补全缺失/空值的必需口令变量（设为 CHANGE_ME_* 占位符）
    ensure_required_secret_vars "$env_file" || _need_gen=1
    if [ "$_need_gen" -eq 1 ]; then
      log_info "检测到 ${env_file} 中有变量需要补全，调用 gen-passwords.sh 生成随机口令并替换占位符"
      if [ -f "$GEN_PASSWORDS_SH" ]; then
        local -a gp_args_fix=()
        if [ -n "$OPT_IP" ]; then
          gp_args_fix+=(--ip "$OPT_IP")
        fi
        hc_run_logged "补全缺失口令" bash "$GEN_PASSWORDS_SH" "${gp_args_fix[@]}" || {
          log_error "补全口令失败：请检查 openssl 可用性与 ${env_file} 可写权限"
          return 1
        }
      else
        log_warn "未找到 ${GEN_PASSWORDS_SH}，使用内置回退逻辑补全口令"
        generate_env_inline "$env_file" || return 1
      fi
    else
      log_info ".env 已存在且配置完整（${env_file}），跳过生成（幂等）"
      log_info "如需重新生成全部口令：bash ${GEN_PASSWORDS_SH} --force"
    fi
  else
    if [ ! -f "$example" ]; then
      log_error "缺少 .env 模板：${example}"
      log_error "请从仓库 infra/deploy/.env.example 复制到 ${APP_DIR}/.env.example 后重试"
      return 1
    fi
    install -m 0600 "$example" "$env_file"
    hc_normalize_env_file "$env_file" || return 1
    log_success "已从模板生成：${env_file}（权限 600）"
    if [ -f "$GEN_PASSWORDS_SH" ]; then
      local -a gp_args=()
      if [ -n "$OPT_IP" ]; then
        gp_args+=(--ip "$OPT_IP")
      fi
      hc_run_logged "生成随机强口令" bash "$GEN_PASSWORDS_SH" "${gp_args[@]}" || {
        log_error "口令生成失败：请检查 openssl 可用性（openssl version）与 ${env_file} 可写权限"
        return 1
      }
    else
      log_warn "未找到 ${GEN_PASSWORDS_SH}，使用内置回退逻辑生成口令"
      generate_env_inline "$env_file" || return 1
    fi
  fi
  chmod 600 "$env_file"

  # 4.3 SERVER_IP：--ip 优先覆盖（Kafka 9093 advertised.listeners、SRS candidate、证书 SAN 依赖）
  if [ -n "$OPT_IP" ]; then
    set_env_var_value "$env_file" "SERVER_IP" "$OPT_IP"
  fi
  server_ip="$(grep -E '^SERVER_IP=' "$env_file" | head -n1 | cut -d= -f2- | awk '{print $1}')"
  case "$server_ip" in
    "" | CHANGE_ME_*)
      log_warn "SERVER_IP 仍是占位值（${server_ip:-<空>}）"
      log_warn "将导致：Kafka 9093 advertised.listeners 车端不可达、SRS WebRTC candidate 错误、broker 证书 SAN 不含真实地址"
      log_warn "请编辑 ${env_file} 设置 SERVER_IP=<服务器真实IP>，或使用 --ip <IP> 重新执行 --step 4"
      return 1
      ;;
    *)
      log_success "SERVER_IP=${server_ip}（用于 Kafka 9093 / SRS / 证书 SAN）"
      ;;
  esac

  # 4.4 口令清单与实际使用的口令一致性提示（gen-passwords.sh 与 install.sh 均已生成）
  ensure_passwords_file "$env_file"
  log_warn "口令清单含敏感信息，请立即妥善保存（${PASSWORDS_FILE}，权限 600）"

  # 4.5 Nginx 配置（web-portal：静态资源 + /api 反代网关 + /ws 反代 remote-control）
  ensure_nginx_conf || return 1

  # 4.6 SRS 配置（compose 挂载 ./config/srs.conf；缺失会被 Docker 误建为空目录导致 Step 7 启动失败）
  # candidate 目标地址：SRS_CANDIDATE_IP 优先（双网卡/NAT 场景下“浏览器可达的地址”不等于 SERVER_IP）
  local candidate_ip
  candidate_ip="$(grep -E '^SRS_CANDIDATE_IP=' "$env_file" | head -n1 | cut -d= -f2- | awk '{print $1}')"
  case "$candidate_ip" in
    "" | CHANGE_ME_*) candidate_ip="$server_ip" ;;
  esac
  if [ "$candidate_ip" != "$server_ip" ]; then
    log_info "SRS WebRTC candidate 使用 SRS_CANDIDATE_IP=${candidate_ip}（SERVER_IP=${server_ip} 仅用于 Kafka/同源地址）"
  fi
  ensure_srs_conf "$server_ip" "$candidate_ip" || return 1

  log_success "配置生成完成：${env_file}（权限 600）、${PASSWORDS_FILE}（权限 600）"
}

# =====================================================================
# Step 5：生成 Kafka SASL_SSL 证书
# =====================================================================
step_5_gen_certs() {
  local env_file cert_dir broker_cert san_entries
  env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  load_env "$env_file" || return 1
  cert_dir="${KAFKA_CERTS_DIR:-${APP_DIR}/certs/kafka}"

  # SERVER_IP 必须已配置：证书 SAN 与 Kafka advertised.listeners 都依赖它
  if ! require_env SERVER_IP; then
    log_error "请先设置 SERVER_IP（--ip 参数或编辑 ${env_file}）后重新执行 --step 4"
    return 1
  fi
  if [ ! -f "$GEN_KAFKA_CERTS_SH" ]; then
    log_error "缺少证书生成脚本：${GEN_KAFKA_CERTS_SH}"
    log_error "请确认部署包完整（docs/01 §5 scripts/ 目录）"
    return 1
  fi
  if ! command_exists keytool; then
    log_warn "未检测到 keytool（JKS 生成依赖 JDK）：安装 openjdk-17-jre-headless"
    DEBIAN_FRONTEND=noninteractive apt-get install -y openjdk-17-jre-headless || {
      log_error "安装 openjdk-17-jre-headless 失败：JKS 证书无法生成"
      return 1
    }
  fi

  local -a args=()
  if [ -n "$OPT_IP" ]; then
    args+=(--ip "$OPT_IP")
  fi
  # 非交互模式下让证书脚本的确认步骤自动通过（SAN 漂移自愈需无人值守）
  if [ "$ASSUME_YES" -eq 1 ]; then
    args+=(-y)
  fi
  # 证书脚本自身幂等：JKS 齐备且 SAN 覆盖全部地址 → 跳过；
  # SAN 缺地址（典型：服务器换 IP）→ 复用 CA 仅重签 broker 证书（车端信任链不变）。
  # 此处不再“见 JKS 就跳过”，否则会带着旧 SAN 进入 Step 7，车端 9093 永远连不上。
  hc_run_logged "生成 Kafka SASL_SSL 证书" bash "$GEN_KAFKA_CERTS_SH" "${args[@]}" || {
    log_error "Kafka 证书生成失败；常见原因：openssl/keytool 缺失、${cert_dir} 不可写、CA 私钥丢失"
    return 1
  }

  # 交付前硬校验：broker 证书 SAN 必须含 SERVER_IP（车端 https 主机名校验只比 SAN，缺则连不上 9093）
  # SAN 写法随 openssl 版本不同，统一走 common.sh 的 hc_cert_san_entries 归一后再比对
  broker_cert="${cert_dir}/broker-cert.pem"
  if command_exists openssl && [ -f "$broker_cert" ]; then
    san_entries="$(hc_cert_san_entries "$broker_cert")"
    if printf '%s\n' "$san_entries" | grep -qxF "IP:${SERVER_IP}"; then
      log_success "broker 证书 SAN 已包含 SERVER_IP=${SERVER_IP}"
    else
      log_error "broker 证书 SAN 不含 ${SERVER_IP}（当前 SAN：$(printf '%s ' "$san_entries")）"
      log_error "车端以 ${SERVER_IP}:9093 接入会因主机名/SAN 校验失败而连不上（属 Broker 侧证书问题，车端改不了）"
      log_error "修复后重跑 --step 5："
      log_error "  sudo bash ${GEN_KAFKA_CERTS_SH} --ip ${SERVER_IP} --broker-only    # 复用 CA，车端无需换证书"
      log_error "  多个接入地址（内网 + 公网）：--ip <主地址> --san-ip <次地址>，或写入 ${env_file} 的 KAFKA_CERT_SAN_IPS"
      return 1
    fi
  fi
  log_success "Kafka 证书就绪：${cert_dir}（私钥 600；JKS 组 1001 可读 640）"
}

# =====================================================================
# Step 6：构建业务服务镜像
# =====================================================================
step_6_build_images() {
  if [ "$SKIP_BUILD" -eq 1 ]; then
    log_info "已按 --skip-build 跳过镜像构建"
    if ! docker image ls --format '{{.Repository}}' 2>/dev/null | grep -q '^hunter/'; then
      log_warn "未发现 hunter/* 镜像：请确认已预先构建/导入镜像，否则后续服务无法启动"
    fi
    return 0
  fi
  require_compose_file || return 1
  if ! docker image ls --format '{{.Repository}}' 2>/dev/null | grep -q '^hunter/'; then
    log_info "未发现既有 hunter/* 镜像：执行首次构建"
  else
    log_info "已存在 hunter/* 镜像：仍执行构建以保证版本一致（可用 --skip-build 跳过）"
  fi

  mkdir -p "$DEPLOY_LOG_DIR"
  local rc=0
  log_info "执行 compose build --parallel（构建日志：${BUILD_LOG}）"
  compose build --parallel 2>&1 | tee "$BUILD_LOG" || rc=$?
  if [ "$rc" -ne 0 ]; then
    log_error "镜像构建失败（退出码 ${rc}），构建日志最后 50 行："
    tail -n 50 "$BUILD_LOG" >&2 || true
    log_error "排查建议：① 基础镜像拉取（python:3.11-slim / gcr.io/distroless）需出网，可配置 /etc/docker/daemon.json 的 registry-mirrors；② 前端 npm ci 失败多为网络/私有源；③ df -h 检查磁盘；④ 完整日志：${BUILD_LOG}"
    return 1
  fi
  log_success "镜像构建完成（日志：${BUILD_LOG}）"
  docker images --format '{{.Repository}}:{{.Tag}}\t{{.Size}}' | grep -E '^hunter/' ||
    log_warn "未列出 hunter/* 镜像：请核对 compose 的 image 字段（IMAGE_PREFIX/ VERSION）"
}

# =====================================================================
# Step 7：启动中间件（按依赖顺序 + 就绪等待）
# =====================================================================
# ensure_kafka_certs_readable <cert_dir>：保证 Kafka broker（容器 user 1001:1001）可读取 JKS。
# 背景：compose 将 ./certs/kafka 只读挂入以 1001 运行的 kafka 容器；若 kafka.keystore.jks /
# kafka.truststore.jks 仍为 root:root 0600（旧版 gen-kafka-certs.sh 产物），broker 加载 keystore
# 会 Permission denied → SASL_SSL(EXTERNAL 9093) 监听初始化失败 → 整个 broker 起不来（连 INTERNAL 9092
# 也不监听），Step 7 表现为“Kafka broker 在 90s 内未就绪”。幂等：仅在该文件存在且组不可读时修正。
ensure_kafka_certs_readable() {
  local cert_dir="${1:-${APP_DIR}/certs/kafka}" f gid="${KAFKA_CERT_GID:-1001}"
  for f in "${cert_dir}/kafka.keystore.jks" "${cert_dir}/kafka.truststore.jks"; do
    [ -f "$f" ] || continue
    # 必须同时满足：属组恰为 broker gid 且组可读，才视为已就绪；否则 chgrp + 0640（组不存在则退回 0644）。
    # ⚠ 仅凭权限位判断会漏掉 root:root 640（组是 root 而非 1001，容器 1001 落到 other 仍读不到 → broker 起不来）。
    cur_group="$(stat -c '%g' "$f" 2>/dev/null)"
    cur_mode="$(stat -c '%a' "$f" 2>/dev/null)"
    if [ "$cur_group" = "$gid" ] && printf '%s' "$cur_mode" | grep -qE '^0?[0-7][4-7][0-7]$'; then
      continue
    fi
    if chgrp "$gid" "$f" 2>/dev/null; then
      chmod 640 "$f"
      log_success "已修正 Kafka JKS 权限（供 broker 1001 读取）：$f"
    else
      chmod 644 "$f"
      log_warn "无法 chgrp $gid，已将 $f 置 0644（仅单机可接受）"
    fi
  done

  # ---- vehicle-service 签发客户端证书需读 ca-key.pem（契约 x-hunter-cert-policy.ca_key_security）----
  # 方案：保留原 root:root 0600 属主属组 + 通过 POSIX ACL 给 gid 10001 只读（不入镜像层/日志）；
  # 无 setfacl 环境（最小化镜像）时退回 0640 + chgrp 10001（单机可接受）。
  local ca_key="${cert_dir}/ca-key.pem" vehicle_gid="${VEHICLE_SERVICE_GID:-10001}"
  if [ -f "$ca_key" ]; then
    if command -v setfacl >/dev/null 2>&1; then
      # 幂等：先 -s 重置再 -m 添加（避免历史 ACL 累积）
      if setfacl -m "g:${vehicle_gid}:r--" "$ca_key" 2>/dev/null; then
        log_success "已为 vehicle-service (gid ${vehicle_gid}) 授 ca-key.pem 只读 ACL：$ca_key"
      else
        log_warn "setfacl 授权失败（SELinux/文件系统不支持），回退 0640 + chgrp"
        chgrp "$vehicle_gid" "$ca_key" 2>/dev/null || true
        chmod 640 "$ca_key"
      fi
    else
      log_warn "未安装 setfacl（建议 apt install acl），回退 0640 + chgrp ${vehicle_gid}"
      chgrp "$vehicle_gid" "$ca_key" 2>/dev/null || true
      chmod 640 "$ca_key"
    fi
  fi
  return 0
}

step_7_start_middleware() {
  local env_file
  env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  load_env "$env_file" || return 1
  require_compose_file || return 1
  require_no_production_override || return 1   # G-03 硬闸：首个 compose 动作前拦截 override 降级

  # 7.1 PostgreSQL 15（含 TimescaleDB 扩展，契约单实例形态；docs/01 §1.4①⑧）
  hc_run_logged "启动 postgres" compose up -d postgres || return 1
  wait_for "docker exec ${C_POSTGRES} pg_isready -U '${POSTGRES_USER}' -d '${POSTGRES_DB}'" \
    "PostgreSQL（库 ${POSTGRES_DB}）" 60 || return 1

  # 7.2 TimescaleDB 独立实例（仅当编排中存在 timescale 服务时启动）
  if compose_service_exists timescale; then
    hc_run_logged "启动 timescale" compose up -d timescale || return 1
    wait_for "docker exec ${C_TIMESCALE} pg_isready -U '${TIMESCALE_USER:-hunter}' -d '${TIMESCALE_DB:-hunter_ts}'" \
      "TimescaleDB（宿主 127.0.0.1:5433）" 60 || return 1
  else
    log_info "编排中无 timescale 服务：采用契约单实例形态（时序表与业务表同库），跳过"
  fi

  # 7.3 Redis 7（AOF + 密码认证；docs/01 §1.1）
  hc_run_logged "启动 redis" compose up -d redis || return 1
  wait_for "docker exec ${C_REDIS} redis-cli --no-auth-warning -a '${REDIS_PASSWORD}' ping | grep -q PONG" \
    "Redis（AOF）" 30 || return 1

  # 7.4 ZooKeeper 3.8 + Kafka 3.6（内部 9092 / 外部 SASL_SSL 9093）
  # 先幂等修正 JKS 权限（Step 5 命中“证书已存在”会跳过生成，存量 0600 需在此修复）
  ensure_kafka_certs_readable "${KAFKA_CERTS_DIR:-${APP_DIR}/certs/kafka}"
  hc_run_logged "启动 zookeeper kafka" compose up -d zookeeper kafka || return 1
  wait_for "kafka_broker_ready ${C_KAFKA}" "Kafka broker（9092 内部 / 9093 车端 SASL_SSL）" 90 || return 1

  # 7.5 MinIO（9000 API / 9001 Console）
  hc_run_logged "启动 minio" compose up -d minio || return 1
  wait_for "curl -sf -m 5 $(minio_health_url) >/dev/null" "MinIO（9000/9001）" 30 || return 1

  # 7.6 SRS 5.0（RTMP 1935 / WebRTC 8000udp / HTTP API 9090）
  hc_run_logged "启动 srs" compose up -d srs || return 1
  wait_for "curl -sf -m 5 $(srs_health_url) >/dev/null" "SRS（RTMP 1935 / WebRTC 8000udp）" 30 || return 1

  log_success "中间件全部就绪"
  compose ps || true
}

# =====================================================================
# Step 8~10：数据层初始化（数据库 / Kafka Topic / MinIO Bucket）
# =====================================================================
# ensure_app_file <相对路径>：确保 ${APP_DIR} 下文件就位（缺失时从仓库 infra/deploy 复制）
ensure_app_file() {
  local rel="$1"
  local target="${APP_DIR}/${rel}"
  local fallback="${APP_DIR}/infra/deploy/${rel}"
  if [ -f "$target" ]; then
    return 0
  fi
  if [ -f "$fallback" ]; then
    install -d -m 0755 "$(dirname "$target")"
    install -m 0644 "$fallback" "$target"
    log_success "已复制部署产物：infra/deploy/${rel} → ${target}"
    return 0
  fi
  log_error "缺少部署文件：${target}（来源：infra/deploy/${rel}）"
  return 1
}

step_8_init_db() {
  local env_file f
  env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  load_env "$env_file" || return 1

  # SQL 产物由 contracts/database/ddl 生成（docs/01 §5，勿手改）
  for f in schema.sql timescaledb.sql init-data.sql; do
    ensure_app_file "sql/${f}" || return 1
  done
  if [ ! -f "$INIT_DB_SH" ]; then
    log_error "缺少脚本：${INIT_DB_SH}（请确认部署包 scripts/ 完整）"
    return 1
  fi
  hc_run_logged "初始化数据库（schema.sql → timescaledb.sql → init-data.sql）" bash "$INIT_DB_SH" || {
    log_error "数据库初始化失败：请检查容器状态（docker logs ${C_POSTGRES} --tail=100）与 SQL 日志"
    return 1
  }
  log_success "数据库初始化完成（库 ${POSTGRES_DB}，容器 ${C_POSTGRES}）"
}

step_9_init_kafka() {
  local env_file
  env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  load_env "$env_file" || return 1
  if [ ! -f "$INIT_KAFKA_SH" ]; then
    log_error "缺少脚本：${INIT_KAFKA_SH}（请确认部署包 scripts/ 完整）"
    return 1
  fi
  hc_run_logged "创建 Kafka 内部 Topic（7 个平台 Topic + 7 个死信）" bash "$INIT_KAFKA_SH" || {
    log_error "Kafka Topic 初始化失败：请检查 broker 日志（docker logs ${C_KAFKA} --tail=100）与认证配置（KAFKA_INTERNAL_SECURITY_PROTOCOL）"
    return 1
  }
  log_success "Kafka 内部 Topic 初始化完成"
}

step_10_init_minio() {
  local env_file
  env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  load_env "$env_file" || return 1
  if [ ! -f "$INIT_MINIO_SH" ]; then
    log_error "缺少脚本：${INIT_MINIO_SH}（请确认部署包 scripts/ 完整）"
    return 1
  fi
  hc_run_logged "创建 MinIO Bucket（7 个）与生命周期规则" bash "$INIT_MINIO_SH" || {
    log_error "MinIO 初始化失败：请检查 MinIO 日志（docker logs ${C_MINIO} --tail=100）与 MINIO_ROOT_USER/PASSWORD"
    return 1
  }
  log_success "MinIO Bucket 与生命周期规则初始化完成"
}

# =====================================================================
# Step 11：启动业务服务（采集 → 分析/Flink → 业务 → 网关 → 前端）
# =====================================================================
step_11_start_services() {
  local env_file gateway_port scene_port collector_port analytics_port ota_port remote_port vil_port web_port
  env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  load_env "$env_file" || return 1
  require_compose_file || return 1
  require_no_production_override || return 1   # G-03 硬闸（与 step_7 双保险）

  gateway_port="${API_GATEWAY_PORT:-8080}"
  scene_port="${SCENE_SERVICE_PORT:-8081}"
  collector_port="${DATA_COLLECTOR_PORT:-8082}"
  analytics_port="${DATA_ANALYTICS_PORT:-8083}"
  ota_port="${OTA_SERVICE_PORT:-8084}"
  remote_port="${REMOTE_CONTROL_PORT:-8085}"
  vil_port="${VIL_FORWARDER_PORT:-8090}"
  web_port="${WEB_PORT:-80}"

  # 11.1 采集与实时分析（消费者先就绪，避免消息积压/丢包窗口）
  hc_run_logged "启动 data-collector" compose up -d data-collector || return 1
  wait_for "service_health_ok ${collector_port}" "data-collector（${collector_port}）" 120 || return 1
  # 模块表要求 7 个服务全量启动（data-analytics / vil-forwarder 亦属核心模块，与采集同批次）
  hc_run_logged "启动 data-analytics" compose up -d data-analytics || return 1
  wait_for "service_health_ok ${analytics_port}" "data-analytics（${analytics_port}）" 120 || return 1
  # VIL 数据面旁路（消费 telemetry_clean → carla.{sim_id}.vil_state；会话由 scene-service 写 Redis）
  hc_run_logged "启动 vil-forwarder" compose up -d vil-forwarder || return 1
  wait_for "service_health_ok ${vil_port}" "vil-forwarder（${vil_port}）" 120 || return 1

  # 11.2 Flink 2.1（镜像 hunter-flink/jobs:2.1.1，含 CPython 3.12 + 作业依赖；JobManager 容器内 8081 → 宿主机 8088）
  hc_run_logged "启动 flink-jm flink-tm" compose up -d flink-jm flink-tm || return 1
  wait_for "curl -sf -m 5 $(flink_ui_url)/overview >/dev/null" "Flink JobManager UI（$(flink_ui_url)）" 120 || return 1
  # 提交三个已交付流作业（V1.19.20）：compose 形态此前**没有任何提交入口**（K8s 有 04-submit-job.yaml），
  #   作业全靠人工照 README 敲 `flink run`——漏提即巡检 ⑭ 恒报 RUNNING=0；而 standalone 无 HA，
  #   本步的 `up -d` 一旦 recreate flink-jm/tm 也会冲掉已提交作业。脚本幂等（按作业名去重），
  #   重复续跑 Step 11 不会重复提交；提交失败（凭据/检查点目录/API 改名）在本步真失败，不留到巡检才暴露。
  hc_run_logged "提交 Flink 流作业（幂等）" bash "$SUBMIT_FLINK_JOBS_SH" --env "$env_file" || {
    log_error "Flink 作业提交失败：看上方 submit-flink-jobs.sh 输出的排查建议；修复后可单独重跑 bash ${SUBMIT_FLINK_JOBS_SH}（不需重跑整步）"
    return 1
  }
  # V1.30.8：起对账侧车 flink-job-reconciler（在首次提交成功后启动，避免并发提交）：
  #   standalone Flink 无 HA，flink-jm 容器 OOM/宿主机重启/--force-recreate 后 JobGraph 全丢；
  #   侧车按 JM REST /jobs/overview 对账，作业缺失或终态时自动幂等重提，看板不再恒显 `-` 与「组不存在」。
  #   侧车起不来不阻塞部署（restart: unless-stopped 自动重试），日志：docker logs hunter-flink-job-reconciler。
  if ! hc_run_logged "启动 Flink 作业对账侧车" compose up -d flink-job-reconciler; then
    log_warn "Flink 作业对账侧车启动失败（不影响当前已提交作业；排查：docker compose ps / docker logs hunter-flink-job-reconciler）"
  fi

  # 11.3 业务服务（场景 / OTA / 远程操控 / 车辆接入 provisioning）
  hc_run_logged "启动 scene-service ota-service remote-control vehicle-service" \
    compose up -d scene-service ota-service remote-control vehicle-service || return 1
  wait_for "service_health_ok ${scene_port}" "scene-service（${scene_port}）" 120 || return 1
  wait_for "service_health_ok ${ota_port}" "ota-service（${ota_port}）" 120 || return 1
  wait_for "service_health_ok ${remote_port}" "remote-control（${remote_port}）" 120 || return 1
  local vehicle_port="${VEHICLE_SERVICE_PORT:-8086}"
  wait_for "service_health_ok ${vehicle_port}" "vehicle-service（${vehicle_port}）" 120 || return 1

  # 11.3b 数据消费解析平台（ingest-platform，8089；仅内部 127.0.0.1，不经网关；7 消费者 + orchestrator worker）
  #   V1.20.4 纳入编排。依赖 pg/redis/kafka/minio（Step 7~10 已就绪）；DLT/派生桶由 Step 9/10 初始化。
  hc_run_logged "启动 ingest-platform" compose up -d ingest-platform || return 1
  local ingest_port="${INGEST_PLATFORM_PORT:-8089}"
  wait_for "service_health_ok ${ingest_port}" "ingest-platform（${ingest_port}）" 120 || return 1

  # 11.4 API 网关（对外 8080；依赖全部上游服务）
  hc_run_logged "启动 api-gateway" compose up -d api-gateway || return 1
  wait_for "service_health_ok ${gateway_port}" "api-gateway（${gateway_port}）" 120 || return 1

  # 11.5 前端 web-portal（Nginx + Vue3 dist；对外 80）
  hc_run_logged "启动 web-portal" compose up -d web-portal || return 1
  wait_for "curl -sf -m 5 -o /dev/null http://127.0.0.1:${web_port}/" "web-portal（${web_port}）" 60 || return 1

  log_success "业务服务全部启动就绪"
  compose ps || true
}

# =====================================================================
# Step 12：全栈健康检查
# =====================================================================
step_12_health_check() {
  local env_file rc=0
  env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  load_env "$env_file" || log_warn "无法加载 .env：健康检查将使用内置默认值"
  if [ ! -f "$HEALTH_CHECK_SH" ]; then
    log_warn "缺少 ${HEALTH_CHECK_SH}：跳过健康检查（建议补齐后手工执行）"
    return 0
  fi
  hc_run_logged "全栈健康检查" bash "$HEALTH_CHECK_SH" || rc=$?
  case "$rc" in
    0)
      log_success "健康检查全部通过"
      return 0
      ;;
    1)
      log_warn "健康检查存在告警项（exit=1）：部署继续，但请处理告警（详见上方输出与 ${LOG_FILE}）"
      return 0
      ;;
    *)
      log_error "健康检查存在失败项（exit=${rc}）"
      log_error "排查建议：① 重新执行 bash ${HEALTH_CHECK_SH} 查看明细；② cd ${APP_DIR} && docker compose ps；③ docker compose logs --tail=100 <service>"
      return 1
      ;;
  esac
}

# =====================================================================
# Step 13：输出部署摘要
# =====================================================================
# G-06：admin 初始口令展示（不再存在固定默认口令 Hunter@2025）：
# 取 .env 的 ADMIN_PASSWORD（gen-passwords.sh 随机生成）；未生成时提示重置路径
detect_admin_password() {
  if [ -n "${ADMIN_PASSWORD:-}" ] && [ "${ADMIN_PASSWORD}" != "CHANGE_ME_ADMIN_PASSWORD" ]; then
    printf '%s' "${ADMIN_PASSWORD}"
  else
    printf '%s' "（随机口令见 ${PASSWORDS_FILE:-passwords.txt} 的 ADMIN_PASSWORD；若未生成则 admin 为禁用态，需运维重置）"
  fi
}

step_13_print_summary() {
  local env_file server_ip web_port gateway_port minio_port admin_pass
  env_file="${ENV_FILE_ARG:-${HUNTER_ENV_FILE:-${APP_DIR}/.env}}"
  load_env "$env_file" >/dev/null 2>&1 || log_warn "无法加载 ${env_file}：摘要中部分字段使用默认值"
  server_ip="${SERVER_IP:-$(hc_detect_server_ip)}"
  web_port="${WEB_PORT:-80}"
  gateway_port="${API_GATEWAY_PORT:-8080}"
  minio_port="${MINIO_CONSOLE_PORT:-9001}"
  admin_pass="$(detect_admin_password)"

  printf '\n%s\n' "${C_GREEN}================= ✅ HunterCore 部署成功 =================${C_RESET}"
  printf '%s\n' "  前端管理后台 : http://${server_ip}:${web_port}/"
  printf '%s\n' "  API 网关     : http://${server_ip}:${gateway_port}/api/v1"
  printf '%s\n' "  接口文档     : http://${server_ip}:${gateway_port}/docs"
  printf '%s\n' "  MinIO 控制台 : http://${server_ip}:${minio_port}/"
  printf '%s\n' "  Flink 控制台 : $(flink_ui_url)/   (仅 127.0.0.1，需 SSH 隧道)"
  printf '%s\n' "  SRS HTTP API : $(srs_health_url)   (仅 127.0.0.1)"
  printf '%s\n' "  Kafka 车端接 : ${server_ip}:9093 (SASL_SSL + SCRAM-SHA-512)"
  printf '%s\n' "  默认管理员   : admin / ${admin_pass}   ⚠ G-06：无固定默认口令；首次登录强制改密"
  printf '%s\n' "----------------------------------------------------------"
  printf '%s\n' "  配置文件     : ${env_file}（600）、${APP_DIR}/config/（nginx/daemon）"
  printf '%s\n' "  口令清单     : ${PASSWORDS_FILE}（600，请立即离线保存）"
  printf '%s\n' "  证书目录     : ${KAFKA_CERTS_DIR:-${APP_DIR}/certs/kafka}"
  printf '%s\n' "  数据目录     : ${DATA_DIR}（postgresql/kafka/minio/redis/flink/backups）"
  printf '%s\n' "  日志         : ${LOG_FILE}、${LOG_DIR}/{deploy,backups,check}/"
  printf '%s\n' "  服务状态     : cd ${APP_DIR} && docker compose ps"
  printf '%s\n' "  下一步操作   :"
  printf '%s\n' "    1) 登录前端修改 admin 口令，并创建业务账号/车辆台账（HUNTER-001 仅为验证车辆）"
  printf '%s\n' "    2) 运行健康检查与巡检：bash ${HEALTH_CHECK_SH} ｜ bash ${DAILY_CHECK_SH}"
  printf '%s\n' "    3) 车端接入：配置 Kafka SASL_SSL(9093) 客户端证书与 SCRAM 账号，Topic 前缀 hunter.{vehicle_id}.*"
  printf '%s\n' "    4) 生产环境务必启用 HTTPS/WSS（域名 + TLS 1.3）；MinIO Console 已绑 127.0.0.1，运维经 SSH 隧道访问"
  printf '%s\n' "${C_GREEN}==========================================================${C_RESET}"
  log_success "部署摘要已输出，完整日志：${LOG_FILE}"
}

# =====================================================================
# 步骤调度与统一错误处理
# =====================================================================
# run_step <步骤号> <描述> <步骤函数>：统一打印分隔线、成功/失败信息与排查建议
run_step() {
  local step_no="$1" step_desc="$2"
  shift 2
  local rc=0
  log_info "===== Step ${step_no}/${TOTAL_STEPS}: ${step_desc} ====="
  "$@" || rc=$?
  if [ "$rc" -eq 0 ]; then
    log_success "✓ Step ${step_no} 完成：${step_desc}"
    return 0
  fi
  log_error "✗ Step ${step_no}/${TOTAL_STEPS} 失败：${step_desc}（退出码 ${rc}）"
  log_error "排查建议："
  log_error "  1) 查看完整日志：${LOG_FILE}；构建日志：${BUILD_LOG}"
  log_error "  2) 查看容器状态：cd ${APP_DIR} && docker compose ps"
  log_error "  3) 查看容器日志：cd ${APP_DIR} && docker compose logs --tail=200 <service>"
  log_error "  4) 修复后从该步续跑：bash $0 --step ${step_no} -y（续跑到底）；只重跑该步：bash $0 --only-step ${step_no} -y"
  log_error "  5) 需要重来时先卸载（保留数据）：bash ${UNINSTALL_SH} --keep-data"
  exit 1
}

run_all_steps() {
  local n
  for n in $(seq 1 "$TOTAL_STEPS"); do
    if [ "$n" -lt "$START_STEP" ]; then
      log_info "跳过 Step ${n}/${TOTAL_STEPS}（起点 ${START_STEP}）：${STEP_DESCRIPTIONS[$((n - 1))]}"
      continue
    fi
    # 上界跳过必须写成独立 if：`[ "$n" -gt "$STOP_STEP" ] && continue` 这类写法在 set -e 下
    #   会因条件为假返回 1 而直接终止脚本（末步必然踩到）。
    if [ "$n" -gt "$STOP_STEP" ]; then
      log_info "跳过 Step ${n}/${TOTAL_STEPS}（终点 ${STOP_STEP}）：${STEP_DESCRIPTIONS[$((n - 1))]}"
      continue
    fi
    case "$n" in
      1) run_step 1 "${STEP_DESCRIPTIONS[0]}" step_1_system_init ;;
      2) run_step 2 "${STEP_DESCRIPTIONS[1]}" step_2_install_docker ;;
      3) run_step 3 "${STEP_DESCRIPTIONS[2]}" step_3_prepare_dirs ;;
      4) run_step 4 "${STEP_DESCRIPTIONS[3]}" step_4_gen_config ;;
      5) run_step 5 "${STEP_DESCRIPTIONS[4]}" step_5_gen_certs ;;
      6) run_step 6 "${STEP_DESCRIPTIONS[5]}" step_6_build_images ;;
      7) run_step 7 "${STEP_DESCRIPTIONS[6]}" step_7_start_middleware ;;
      8) run_step 8 "${STEP_DESCRIPTIONS[7]}" step_8_init_db ;;
      9) run_step 9 "${STEP_DESCRIPTIONS[8]}" step_9_init_kafka ;;
      10) run_step 10 "${STEP_DESCRIPTIONS[9]}" step_10_init_minio ;;
      11) run_step 11 "${STEP_DESCRIPTIONS[10]}" step_11_start_services ;;
      12) run_step 12 "${STEP_DESCRIPTIONS[11]}" step_12_health_check ;;
      13) run_step 13 "${STEP_DESCRIPTIONS[12]}" step_13_print_summary ;;
      *) log_error "内部错误：未知步骤 ${n}"; exit 1 ;;
    esac
  done
}

# =====================================================================
# 入口
# =====================================================================
main() {
  local start_ts elapsed
  parse_args "$@"
  hc_log_begin
  TMP_DIR="$(mktemp -d)"
  trap 'rm -rf "${TMP_DIR:-}"' EXIT
  start_ts="$(date +%s)"

  log_info "HunterCore 一键部署启动（APP_DIR=${APP_DIR}，脚本=${SCRIPT_DIR}/install.sh）"
  log_info "日志文件：${LOG_FILE}（另开终端 tail -f 可实时跟踪）"
  log_info "开始时间：$(date '+%Y-%m-%d %H:%M:%S')"

  preflight
  show_plan
  run_all_steps

  elapsed=$(( $(date +%s) - start_ts ))
  if [ "$START_STEP" -gt 1 ] || [ "$STOP_STEP" -lt "$TOTAL_STEPS" ]; then
    # 非全流程（--step 续跑 / --only-step 单步）不得报“全部 13 步完成”；--skip-* 仍是走满 13 步（步内自行跳过）
    log_success "已执行 Step ${START_STEP}-${STOP_STEP}（${TOTAL_STEPS} 步中的 $(( STOP_STEP - START_STEP + 1 )) 步），耗时 ${elapsed}s——本次不是全流程部署"
    if [ "$STOP_STEP" -lt "$TOTAL_STEPS" ]; then
      log_info "如需继续执行后续步骤：bash $0 --step $(( STOP_STEP + 1 )) -y"
    fi
  else
    log_success "全部 ${TOTAL_STEPS} 个步骤执行完成，总耗时 ${elapsed}s"
  fi
  log_info "结束时间：$(date '+%Y-%m-%d %H:%M:%S')"
  log_info "后续运维：health-check.sh（健康检查）/ daily-check.sh（日巡检）/ backup.sh（备份）/ collect-logs.sh（日志收集）"
}

main "$@"