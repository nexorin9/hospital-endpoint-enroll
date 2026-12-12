# Makefile · 终端配置接入管家（hospital-endpoint-enroll）
# 构建 / 测试 / 启动 / 注入样例心跳 / 清理
#
# 用法:
#   make build         构建二进制到 bin/agent
#   make test          跑全套测试（go test ./...）
#   make run           本地启动常驻服务（默认 :8080，依赖 .env 或环境变量）
#   make seed          用 scripts/seed.sh 注入 10 台虚拟终端心跳
#   make clean         清理 bin/ data/ logs/ 中的运行时产物
#
# 备注:
#   - 真实凭据（BAMBOO_*/MDM_*/HEARTBEAT_TOKEN/ITSM_*/LLM_*）必须从环境变量读，
#     不在本 Makefile 中硬编码。复制 .env.example 为 .env 后由本机维护。
#   - 缺 Go 工具链时 `make build/test/run/seed` 会失败；先安装 Go 1.22+ 再跑。

BINARY ?= bin/agent
PKG    ?= ./cmd/agent
LDFLAGS ?= -s -w

.PHONY: build test run seed clean tidy help

help:
	@echo "make build   - build $(BINARY)"
	@echo "make test    - go test ./..."
	@echo "make run     - go run $(PKG) serve"
	@echo "make seed    - scripts/seed.sh 注入 10 台虚拟终端心跳"
	@echo "make clean   - 清理 bin/ data/ logs/ 中的运行时产物（保留 docs/）"

tidy:
	go mod tidy

build: tidy
	@mkdir -p bin
	go build -ldflags='$(LDFLAGS)' -o $(BINARY) $(PKG)
	@echo "built: $(BINARY)"

test:
	go test ./... -count=1

run:
	go run $(PKG) serve

seed:
	@bash scripts/seed.sh

clean:
	@rm -rf bin data/*.db data/*.db-shm data/*.db-wal logs/*.log logs/*.json
	@echo "cleaned runtime artifacts (docs/ preserved)"
