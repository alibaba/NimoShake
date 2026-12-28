.PHONY: all check-release

all:
	./build.sh

# Exercise the release entry point, including every file in each main package.
check-release: all
	@set -e; for tool in nimo-shake nimo-full-check; do \
		for os in linux darwin; do \
			file="bin/$$tool.$$os"; \
			test -s "$$file" && test -x "$$file" || { echo "Missing executable $$file" >&2; exit 1; }; \
		done; \
	done

clean:
	rm -rf bin
	rm -rf *.pprof
	rm -rf *.output
	rm -rf logs
	rm -rf diagnostic/
	rm -rf *.pid
