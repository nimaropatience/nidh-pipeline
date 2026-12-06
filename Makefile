# NIDH prototype commands. On Windows run these from Git Bash (make) or use the
# docker compose command written next to each target.

.PHONY: up down ps health logs clean versions reset load-e1 load-burst load-step load-e6 reconcile fault d1 load-e3 rolling

up:            ## start everything (docker compose up -d)
	docker compose up -d
	@echo "Started. Run 'make health' in about a minute."

down:          ## stop containers, keep data
	docker compose down

ps:            ## list containers and their health
	docker compose ps -a

health:        ## quick health check of brokers, database and topics
	docker exec redpanda-1 rpk cluster health
	docker exec redpanda-1 rpk topic list
	docker exec crdb-1 cockroach node status --insecure --host=crdb-1
	docker exec crdb-1 cockroach sql --insecure --host=crdb-1 -e "SHOW TABLES FROM nidh;"
	docker exec redis redis-cli ping

logs:          ## follow logs of all containers
	docker compose logs -f --tail=50

versions:      ## exact image versions, for THIRD_PARTY.md
	docker compose images

clean:         ## stop and DELETE all data volumes (secure deletion, Annex B)
	docker compose down -v

# ---------- experiments (Milestone 4) ----------
PS = powershell -ExecutionPolicy Bypass -File

reset:         ## empty data tables and cache, archive old logs (before each run)
	$(PS) scripts/reset.ps1

load-e1:       ## E1 baseline, 10 min at 611/k records/s
	docker compose run --rm generator --profile e1

load-burst:    ## E2 campaign burst (30 min)
	docker compose run --rm generator --profile burst

load-step:     ## E2 step stress (2x then 3x plateau)
	docker compose run --rm generator --profile step

load-e6:       ## E6 duplicates: 3% batches re-sent, one 500 batch replayed 3 times
	docker compose run --rm generator --profile e1 --resend-pct 3 --replay500 3 --conflicts 100

reconcile:     ## Annex C: lost / phantom / duplicates
	$(PS) scripts/reconcile.ps1

fault:         ## fault injection, e.g. make fault F=1
	$(PS) scripts/fault.ps1 -F $(F)

d1:            ## durability test D1 (20 kills after ACK)
	$(PS) scripts/d1.ps1

load-e3:       ## E3 read load, 200 users for 10 min (run while load-e1 runs)
	docker compose run --rm --entrypoint python generator -m generator.readload

rolling:       ## E5 rolling restart, e.g. make rolling C=api   (or C=brokers)
	$(PS) scripts/rolling.ps1 -Component $(C)
