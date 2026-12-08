OCB ?= ocb
RECEIVER := receiver/connectiongraphreceiver

.PHONY: test distro distro-windows run-debug
test:
	$(MAKE) -C $(RECEIVER) test vet

# Build the pilot agent with ocb (v0.166.0) into ./_build
distro:
	$(OCB) --config distribution/builder-config.yaml

distro-windows:
	GOOS=windows GOARCH=amd64 $(OCB) --config distribution/builder-config.yaml

run-debug:
	./_build/otelcol-connectiongraph --config distribution/config/debug.yaml
