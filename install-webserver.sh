#!/usr/bin/env bash
# Ultraverse Retail Loyalty Web Demo — One-Shot Setup Script
#
# Run once after cloning/downloading this repository to install all system
# dependencies, build Ultraverse + procpatcher, create the Python venv, and
# prepare the dunnhumby × e-Stat retail dataset so `web_demo.py` can launch
# immediately.
#
# Usage:
#   ./install-webserver.sh [options]
#
# Options:
#   --skip-apt            Skip apt-get system package installation
#   --skip-build          Skip Ultraverse C++ & procpatcher build (if already built)
#   --skip-dataset        Skip e-Stat download and DuckDB dataset generation
#   --households N        Number of households to generate (default: 0 = all 2,467)
#   --data-dir PATH       Dataset output directory (default: scripts/retail_demo/data_full)
#   -h, --help            Show this help message

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RETAIL_DIR="${REPO_ROOT}/scripts/retail_demo"
VENV_DIR="${RETAIL_DIR}/.venv"
DATA_DIR="${RETAIL_DIR}/data_full"
HOUSEHOLDS=0
SKIP_APT=0
SKIP_BUILD=0
SKIP_DATASET=0
GO_VERSION="1.25.6"

usage() {
    sed -n '2,18p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

log() {
    printf '\n\033[1;34m[install-webserver]\033[0m %s\n' "$*"
}

warn() {
    printf '\033[1;33m[install-webserver][WARN]\033[0m %s\n' "$*" >&2
}

die() {
    printf '\033[1;31m[install-webserver][ERROR]\033[0m %s\n' "$*" >&2
    exit 1
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --skip-apt)
            SKIP_APT=1
            shift
            ;;
        --skip-build)
            SKIP_BUILD=1
            shift
            ;;
        --skip-dataset)
            SKIP_DATASET=1
            shift
            ;;
        --households)
            [[ $# -ge 2 ]] || die "--households requires a value"
            HOUSEHOLDS="$2"
            shift 2
            ;;
        --data-dir)
            [[ $# -ge 2 ]] || die "--data-dir requires a value"
            DATA_DIR="$2"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            die "Unknown option: $1 (use --help for usage)"
            ;;
    esac
done

# Resolve relative DATA_DIR against REPO_ROOT
if [[ "${DATA_DIR}" != /* ]]; then
    DATA_DIR="${REPO_ROOT}/${DATA_DIR}"
fi

# ------------------------------------------------------------------------------
# 1. System Packages (Ubuntu / Debian)
# ------------------------------------------------------------------------------
if [[ "${SKIP_APT}" -eq 0 ]]; then
    if command -v apt-get >/dev/null 2>&1; then
        log "Step 1/7: Installing system build & runtime dependencies via apt-get..."
        SUDO=""
        if [[ "${EUID}" -ne 0 ]]; then
            if command -v sudo >/dev/null 2>&1; then
                SUDO="sudo"
            else
                die "Not running as root and 'sudo' is unavailable. Re-run as root or pass --skip-apt."
            fi
        fi

        export DEBIAN_FRONTEND=noninteractive
        ${SUDO} apt-get update

        APT_PKGS=(
            build-essential cmake pkg-config bison flex git curl ca-certificates
            libboost-all-dev libssl-dev zlib1g-dev libzstd-dev
            libprotobuf-dev protobuf-compiler
            libmysqlclient-dev libtbb-dev libtirpc-dev libncurses-dev
            libjemalloc-dev golang-go
            python3 python3-venv python3-pip
        )

        # Install mysql-server / mysql-client ONLY if missing so an already-running
        # system MySQL service is never interrupted, reconfigured, or restarted.
        if ! command -v mysqld >/dev/null 2>&1 && [[ ! -x /usr/sbin/mysqld ]]; then
            APT_PKGS+=(mysql-server)
        else
            log "Existing mysqld detected — leaving system MySQL installation & service untouched."
        fi
        if ! command -v mysql >/dev/null 2>&1 || ! command -v mysqldump >/dev/null 2>&1; then
            APT_PKGS+=(mysql-client)
        fi

        ${SUDO} apt-get install -y "${APT_PKGS[@]}"

        # Upgrade binutils on x86_64 if available (recommended for modern C++ builds)
        if [[ "$(uname -m)" == "x86_64" ]]; then
            ${SUDO} apt-get install -y --only-upgrade binutils binutils-x86-64-linux-gnu || true
        fi
    else
        warn "apt-get not found; skipping OS package installation (assuming dependencies are already installed)."
    fi
else
    log "Step 1/7: Skipping apt-get installation (--skip-apt)."
fi

# Verify CMake >= 3.28
command -v cmake >/dev/null 2>&1 || die "cmake not found. Install CMake 3.28+."
CMAKE_VER="$(cmake --version | head -n1 | awk '{print $3}')"
if ! printf '%s\n%s\n' "3.28.0" "${CMAKE_VER}" | sort -V -C; then
    die "CMake >= 3.28 is required (found ${CMAKE_VER})."
fi

# Verify MySQL binaries (mysqld, mysql, mysqldump)
MYSQLD_BIN="$(command -v mysqld || true)"
if [[ -z "${MYSQLD_BIN}" && -x /usr/sbin/mysqld ]]; then
    MYSQLD_BIN="/usr/sbin/mysqld"
fi
[[ -n "${MYSQLD_BIN}" ]] || die "mysqld not found. Please install mysql-server (MySQL 8.x+)."
command -v mysql >/dev/null 2>&1 || die "mysql client not found. Please install mysql-client."
command -v mysqldump >/dev/null 2>&1 || die "mysqldump not found. Please install mysql-client."
command -v protoc >/dev/null 2>&1 || die "protoc not found. Please install protobuf-compiler."

# ------------------------------------------------------------------------------
# 2. Git Submodules
# ------------------------------------------------------------------------------
log "Step 2/7: Initializing git submodules..."
if [[ -d "${REPO_ROOT}/.git" ]]; then
    git -C "${REPO_ROOT}" submodule update --init --recursive
else
    warn "No .git directory found; skipping submodule initialization."
fi

# ------------------------------------------------------------------------------
# 3. Go Toolchain (pinned Go 1.25.6) & protoc-gen-go@v1.28
# ------------------------------------------------------------------------------
log "Step 3/7: Preparing Go ${GO_VERSION} toolchain & protoc-gen-go@v1.28..."

ensure_go_toolchain() {
    local need_local_go=0
    if ! command -v go >/dev/null 2>&1; then
        need_local_go=1
    else
        local host_go
        host_go="$(go version | awk '{print $3}' | sed 's/^go//')"
        # GOTOOLCHAIN auto-download requires Go >= 1.21
        if ! printf '%s\n%s\n' "1.21.0" "${host_go}" | sort -V -C; then
            need_local_go=1
        fi
    fi

    if [[ "${need_local_go}" -eq 1 ]]; then
        local arch
        case "$(uname -m)" in
            x86_64|amd64) arch="amd64" ;;
            aarch64|arm64) arch="arm64" ;;
            *) die "Unsupported CPU architecture for automatic Go install: $(uname -m)" ;;
        esac
        local local_go_root="${HOME}/.local/go${GO_VERSION}"
        if [[ ! -x "${local_go_root}/bin/go" ]]; then
            log "Installing Go ${GO_VERSION} (${arch}) to ${local_go_root}..."
            mkdir -p "${HOME}/.local"
            local tmp_tgz
            tmp_tgz="$(mktemp /tmp/go${GO_VERSION}.XXXXXX.tar.gz)"
            curl -fsSL "https://go.dev/dl/go${GO_VERSION}.linux-${arch}.tar.gz" -o "${tmp_tgz}"
            rm -rf "${local_go_root}"
            mkdir -p "${local_go_root}"
            tar -C "${local_go_root}" --strip-components=1 -xzf "${tmp_tgz}"
            rm -f "${tmp_tgz}"
        fi
        export PATH="${local_go_root}/bin:${PATH}"
    fi
}

ensure_go_toolchain
export GOTOOLCHAIN="go${GO_VERSION}"
GOPATH_DIR="$(go env GOPATH)"
export PATH="${GOPATH_DIR}/bin:${PATH}"

if ! command -v protoc-gen-go >/dev/null 2>&1; then
    log "Installing protoc-gen-go@v1.28..."
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.28
fi
command -v protoc-gen-go >/dev/null 2>&1 || die "protoc-gen-go not found in PATH (${GOPATH_DIR}/bin)."

# ------------------------------------------------------------------------------
# 4. MySQL Source Tree (libbinlogevents headers)
# ------------------------------------------------------------------------------
log "Step 4/7: Preparing MySQL source tree for libbinlogevents..."
MYSQL_SRC_DIR="${REPO_ROOT}/mysql-server"
if [[ ! -d "${MYSQL_SRC_DIR}/libs/mysql/binlog/event" ]]; then
    git clone https://github.com/mysql/mysql-server.git --depth 1 --branch mysql-9.6.0 "${MYSQL_SRC_DIR}"
fi
if [[ ! -f "${MYSQL_SRC_DIR}/include/my_config.h" || ! -f "${MYSQL_SRC_DIR}/include/mysql_version.h" ]]; then
    log "Generating MySQL autogenerated headers via CMake..."
    cmake -S "${MYSQL_SRC_DIR}" -B "${MYSQL_SRC_DIR}/build"
    cp "${MYSQL_SRC_DIR}/build/include/my_config.h" \
       "${MYSQL_SRC_DIR}/build/include/mysql_version.h" \
       "${MYSQL_SRC_DIR}/include/"
fi

# ------------------------------------------------------------------------------
# 5. Build Ultraverse C++ Engine & procpatcher
# ------------------------------------------------------------------------------
if [[ "${SKIP_BUILD}" -eq 0 ]]; then
    log "Step 5/7: Building Ultraverse (Release) & procpatcher..."
    cmake -S "${REPO_ROOT}" -B "${REPO_ROOT}/build" -DCMAKE_BUILD_TYPE=Release
    cmake --build "${REPO_ROOT}/build" -j"$(nproc)"

    log "Building standalone procpatcher binary..."
    (cd "${REPO_ROOT}/procpatcher" && GOTOOLCHAIN="go${GO_VERSION}" go build -o procpatcher .)
else
    log "Step 5/7: Skipping build (--skip-build)."
    if [[ ! -x "${REPO_ROOT}/procpatcher/procpatcher" ]]; then
        log "Building standalone procpatcher binary..."
        (cd "${REPO_ROOT}/procpatcher" && GOTOOLCHAIN="go${GO_VERSION}" go build -o procpatcher .)
    fi
fi

# ------------------------------------------------------------------------------
# 6. Python Virtual Environment for Retail Web Demo
# ------------------------------------------------------------------------------
log "Step 6/7: Setting up Python virtual environment (${VENV_DIR})..."
if [[ ! -x "${VENV_DIR}/bin/python" ]]; then
    python3 -m venv "${VENV_DIR}"
fi
"${VENV_DIR}/bin/pip" install --upgrade pip
"${VENV_DIR}/bin/pip" install \
    completejourney-py \
    duckdb \
    pyarrow \
    pymysql \
    protobuf \
    xlrd \
    pandas

# ------------------------------------------------------------------------------
# 7. Fetch e-Stat Rice Prices & Generate Retail Dataset (DuckDB)
# ------------------------------------------------------------------------------
if [[ "${SKIP_DATASET}" -eq 0 ]]; then
    if [[ -f "${DATA_DIR}/retail_dataset.duckdb" && -f "${DATA_DIR}/dataset_summary.json" ]]; then
        log "Step 7/7: Existing dataset found at ${DATA_DIR}; reusing."
    else
        log "Step 7/7: Fetching e-Stat rice prices and generating dataset (households=${HOUSEHOLDS})..."
        mkdir -p "${DATA_DIR}"
        if [[ ! -f "${DATA_DIR}/cities_estat.csv" || ! -f "${DATA_DIR}/rice_price_estat.csv" ]]; then
            "${VENV_DIR}/bin/python" "${RETAIL_DIR}/fetch_data.py" --data-dir "${DATA_DIR}"
        else
            log "Existing e-Stat CSVs found in ${DATA_DIR}; reusing."
        fi
        "${VENV_DIR}/bin/python" "${RETAIL_DIR}/prepare_dataset.py" \
            --data-dir "${DATA_DIR}" \
            --households "${HOUSEHOLDS}"
    fi
else
    log "Step 7/7: Skipping dataset generation (--skip-dataset)."
fi

# ------------------------------------------------------------------------------
# Final Verification
# ------------------------------------------------------------------------------
log "Verifying installed artifacts..."
[[ -x "${REPO_ROOT}/build/src/statelogd" ]] || die "Missing build/src/statelogd"
[[ -x "${REPO_ROOT}/build/src/db_state_change" ]] || die "Missing build/src/db_state_change"
[[ -x "${REPO_ROOT}/procpatcher/procpatcher" ]] || die "Missing procpatcher/procpatcher"
[[ -x "${VENV_DIR}/bin/python" ]] || die "Missing ${VENV_DIR}/bin/python"
[[ -f "${DATA_DIR}/retail_dataset.duckdb" ]] || warn "Dataset not found at ${DATA_DIR}/retail_dataset.duckdb (re-run without --skip-dataset)"

cat <<EOF

========================================================================
 Ultraverse Retail Web Demo setup completed!
========================================================================

Start the web server (HTTP mode):
  ${VENV_DIR}/bin/python ${RETAIL_DIR}/web_demo.py --port 8080

Start the web server (HTTPS mode):
  ${VENV_DIR}/bin/python ${RETAIL_DIR}/web_demo.py \\
    --port 8443 \\
    --ssl-cert /path/to/cert.pem \\
    --ssl-priv /path/to/privkey.pem

If you generated the dataset in a custom directory, add:
  --data-dir ${DATA_DIR}

Note: web_demo.py starts its own isolated MySQL instance configured for
Ultraverse retroactive operations (ephemeral port, dedicated datadir/socket,
--no-defaults, --mysqlx=OFF) so it will NOT conflict with an existing system
MySQL service.

Open http://localhost:8080 (or https://localhost:8443) in your browser.
EOF
