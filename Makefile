COMPOSE = docker compose -p ace-friends-analytics -f docker/server/docker-compose.yml
CONFIG = docker/haproxy/haproxy.cfg
APP_REPLICAS ?= 1

.PHONY: deploy render-haproxy-config restart-consumer cleanup-old-color stop-first-release check-color

check-color:
	@case "$(COLOR)" in blue|green) ;; *) echo "Invalid COLOR" >&2; exit 2 ;; esac

deploy: check-color
	@test "$(APP_REPLICAS)" = 1 || { echo "Analytics supports one replica per color" >&2; exit 2; }
	@printf '%s\n' "$(COLOR)" > docker/haproxy/pending-color
	docker build --target production --build-arg ANALYTICS_REVISION=$$(git rev-parse HEAD) -t ace-friends-analytics:$(COLOR) .
	$(COMPOSE) up -d --no-deps --force-recreate app-$(COLOR)

render-haproxy-config:
	@case "$(ACTIVE_COLOR)" in blue|green) ;; *) exit 2 ;; esac
	sed 's/@COLOR@/$(ACTIVE_COLOR)/g' $(CONFIG).in > $(CONFIG).tmp
	chmod 0644 $(CONFIG).tmp
	mv $(CONFIG).tmp $(CONFIG)

restart-consumer: check-color
	$(COMPOSE) up -d --no-deps --force-recreate --wait --wait-timeout 75 consumer

stop-first-release:
	$(COMPOSE) stop consumer haproxy

cleanup-old-color: check-color
	@set -e; case "$(COLOR)" in blue) old=green ;; green) old=blue ;; esac; \
		id=$$($(COMPOSE) ps -q app-$$old); \
		if test -n "$$id" && grep -qx '$(COLOR)' docker/haproxy/pending-color && grep -q 'default_backend controllers_$(COLOR)$$' $(CONFIG); then \
			docker stop "$$id"; \
	fi
