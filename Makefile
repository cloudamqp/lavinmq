BINS := bin/lavinmq bin/lavinmqctl bin/lavinmqperf
SOURCES := $(shell find src/ -name '*.cr' 2> /dev/null)
PERF_SOURCES := $(shell find src/lavinmqperf -name '*.cr' 2> /dev/null)
CTL_SOURCES := $(shell find src/lavinmqctl -name '*.cr' 2> /dev/null)
VIEW_SOURCES := $(wildcard views/*.shtml)
VIEW_TARGETS := $(patsubst views/%.shtml,static/%.html,$(VIEW_SOURCES))
VIEW_PARTIALS := $(wildcard views/partials/*.shtml)
JS := static/js/lib/uplot.esm.js static/js/lib/uplot.css static/js/lib/elements-8.2.0.js static/js/lib/elements-8.2.0.css $(wildcard static/js/*.js)
CRYSTAL_FLAGS := --release
override CRYSTAL_FLAGS += --stats --link-flags="$(LDFLAGS)"
# The garbage collector to build with:
#   vendored  libgc, built from cloudamqp/bdwgc
#   system    libgc, as installed on the system
#   lavinmq   the experimental one in src/stdlib/gc_lavinmq.cr
GC ?= vendored
# Was how to choose the system libgc, don't silently build with another one
ifneq ($(origin LIBGC),undefined)
$(error LIBGC is replaced by GC, use GC=system to link the system libgc)
endif
ifeq ($(GC),vendored)
LIBGC := ext/libgc.a
export CRYSTAL_LIBRARY_PATH := $(abspath $(dir $(LIBGC))):$(shell crystal env CRYSTAL_LIBRARY_PATH)
export LIBGC_VERSION := $(shell sed -n 's/^VERSION := //p' packaging/libgc/Makefile)
GC_FLAGS := -Dpatched_libgc
else ifeq ($(GC),lavinmq)
GC_FLAGS := -Dgc_none -Dgc_lavinmq
# Standalone specs may not require the collector. Only add it for explicit
# paths (including file:line), since any input disables spec discovery.
ifneq ($(wildcard $(subst :, ,$(SPEC))),)
SPEC_GC := src/stdlib/gc_lavinmq.cr
endif
else ifneq ($(GC),system)
$(error Unknown GC "$(GC)", use vendored, system or lavinmq)
endif
override CRYSTAL_FLAGS += $(GC_FLAGS)

.DELETE_ON_ERROR:

.DEFAULT_GOAL := all

.PHONY: all
all: $(BINS)

bin/%: src/%.cr $(SOURCES) lib $(JS) $(DOCS) $(LIBGC) | bin
	crystal build $< -o $@ $(CRYSTAL_FLAGS)

bin/lavinmq: src/lavinmq.cr $(SOURCES) $(VIEW_TARGETS) lib $(JS) $(DOCS) $(LIBGC) | bin
	crystal build $< -o $@ $(CRYSTAL_FLAGS)

bin/%-debug: src/%.cr $(SOURCES) lib $(JS) $(DOCS) $(LIBGC) | bin
	crystal build $< -o $@ --debug $(CRYSTAL_FLAGS)

bin/lavinmq-debug: src/lavinmq.cr $(SOURCES) $(VIEW_TARGETS) lib $(JS) $(DOCS) $(LIBGC) | bin
	crystal build $< -o $@ --debug $(CRYSTAL_FLAGS)

bin/lavinmqctl: src/lavinmqctl.cr $(CTL_SOURCES) lib | bin
	crystal build $< -o $@ -Dgc_none $(CRYSTAL_FLAGS)

bin/lavinmqperf: src/lavinmqperf.cr $(PERF_SOURCES) lib $(LIBGC) | bin
	crystal build $< -o $@ $(CRYSTAL_FLAGS)

bin/stress: extras/stress.cr lib $(LIBGC) | bin
	crystal build $< -o $@ $(CRYSTAL_FLAGS)

SHOVEL_TEST_SOURCES := $(shell find extras/shovel_test -name '*.cr' 2> /dev/null)
bin/shovel-test: extras/shovel_test.cr $(SHOVEL_TEST_SOURCES) lib $(LIBGC) | bin
	crystal build $< -o $@ $(CRYSTAL_FLAGS)

ext/libgc.a: packaging/libgc/Makefile
	$(MAKE) -C packaging/libgc
	mkdir -p $(@D)
	cp packaging/libgc/bdwgc/.libs/libgc.a $@

.PHONY: shovel-test
shovel-test: bin/shovel-test
	bin/shovel-test

.PHONY: stress
stress: bin/stress
	$<

.PHONY: benchmark
benchmark: extras/benchmark.sh bin/lavinmqperf bin/lavinmqctl
	$<

lib: shard.yml shard.lock
	shards install --production

bin static/js/lib man1:
	mkdir -p $@

static/js/lib/uplot.esm.js: | static/js/lib
	curl --fail --retry 5 -sL https://registry.npmjs.org/uplot/-/uplot-1.6.32.tgz | \
	tar -zxOf- package/dist/uPlot.esm.js > $@
	[ "5dd9b3281aa64b461b42d9945f6adb2649d346502b12281a9ae0d46599a80eba *$@" = "$$(openssl dgst -sha256 -r $@)" ]

static/js/lib/uplot.css: | static/js/lib
	curl --fail --retry 5 -sL https://registry.npmjs.org/uplot/-/uplot-1.6.32.tgz | \
	tar -zxOf- package/dist/uPlot.min.css > $@
	[ "df630c6a8d6f8eeaff264b50f73ce5b114f646ffd9a0bb74f049b0a00135fa04 *$@" = "$$(openssl dgst -sha256 -r $@)" ]

static/js/lib/elements-8.2.0.js: | static/js/lib
	curl --fail --retry 5 -sL https://registry.npmjs.org/@stoplight/elements/-/elements-8.2.0.tgz | \
	tar -zxOf- package/web-components.min.js > $@
	[ "598862da6d551769ebad9d61d4e3037535de573a13d3e0bd1ded4c5fc65c5885 *$@" = "$$(openssl dgst -sha256 -r $@)" ]

static/js/lib/elements-8.2.0.css: | static/js/lib
	curl --fail --retry 5 -sL https://registry.npmjs.org/@stoplight/elements/-/elements-8.2.0.tgz | \
	tar -zxOf- package/styles.min.css > $@
	[ "119784e23ffc39b6fa3fdb3df93f391f8250e8af141b78dfc3b6bed86079f93b *$@" = "$$(openssl dgst -sha256 -r $@)" ]

man1/lavinmq.1: bin/lavinmq | man1
	help2man -Nn "fast and advanced message queue server" $< -o $@

man1/lavinmqctl.1: bin/lavinmqctl | man1
	help2man -Nn "control utility for lavinmq server" $< -o $@

man1/lavinmqperf.1: bin/lavinmqperf | man1
	help2man -Nn "performance testing tool for amqp servers" $< -o $@

MANPAGES := man1/lavinmq.1 man1/lavinmqctl.1 man1/lavinmqperf.1

.PHONY: man
man: $(MANPAGES)

.PHONY: js
js: $(JS)

# Download all build dependencies, so that make can then run without network access
.PHONY: deps
deps: js lib
	$(if $(LIBGC),$(MAKE) -C packaging/libgc fetch)

bin/ameba: lib/ameba | bin
	crystal build lib/ameba/bin/ameba.cr -o $@

lib/ameba: shard.yml shard.lock
	shards install

.PHONY: lint
lint: bin/ameba
	$< src/ spec/

.PHONY: lint-js
lint-js:
	npx standard static/js

.PHONY: lint-openapi
lint-openapi:
	npx --yes --package=@stoplight/spectral-cli --package=@stoplight/spectral-rulesets@1.22.2 spectral --ruleset openapi/.spectral.json lint static/docs/openapi.yaml

SPEC_SOURCES := $(shell find spec -name '*.cr' 2> /dev/null)
# How many processes `make test` splits the suite over, SPEC_JOBS=1 for one. More
# than the cores is faster, as the specs mostly wait, but then the specs that
# depend on timing start to fail.
SPEC_JOBS ?= $(shell getconf _NPROCESSORS_ONLN)

bin/lavinmq-spec: $(SPEC_SOURCES) $(SOURCES) $(VIEW_TARGETS) lib $(LIBGC) | bin
	find spec -name '*_spec.cr' | sort | sed 's|.*|require "../&"|' > $@.cr
	crystal build $@.cr -o $@ $(GC_FLAGS)

# The whole suite is compiled once, kept until a source changes, and run in
# parallel. With SPEC only those specs are compiled, and run in one process.
.PHONY: test
ifeq ($(SPEC),)
test: bin/lavinmq-spec
	spec/run_parallel.sh $(SPEC_JOBS) $< --verbose $(if $(TAGS),--tag '$(TAGS)')
else
test: lib views $(LIBGC)
	crystal spec $(GC_FLAGS) --order random --verbose $(if $(TAGS),--tag '$(TAGS)') $(SPEC_GC) $(SPEC)
endif

.PHONY: format
format:
	crystal tool format --check

DESTDIR :=
PREFIX := /usr
BINDIR := $(PREFIX)/bin
DOCDIR := $(PREFIX)/share/doc
MANDIR := $(PREFIX)/share/man
SYSCONFDIR := /etc
UNITDIR := /lib/systemd/system
SYSUSERSDIR := /usr/lib/sysusers.d
SHAREDSTATEDIR := /var/lib

.PHONY: install
install: $(BINS) $(MANPAGES) extras/lavinmq.ini extras/lavinmq.service extras/lavinmq.sysusers README.md CHANGELOG.md NOTICE
	install -D -m 0755 -t $(DESTDIR)$(BINDIR) $(BINS)
	install -D -m 0644 -t $(DESTDIR)$(MANDIR)/man1 $(MANPAGES)
	install -D -m 0644 extras/lavinmq.ini $(DESTDIR)$(SYSCONFDIR)/lavinmq/lavinmq.ini
	install -D -m 0644 extras/lavinmq.service $(DESTDIR)$(UNITDIR)/lavinmq.service
	install -D -m 0644 extras/lavinmq.sysusers $(DESTDIR)$(SYSUSERSDIR)/lavinmq.conf
	install -D -m 0644 -t $(DESTDIR)$(DOCDIR)/lavinmq README.md NOTICE
	install -D -m 0644 CHANGELOG.md $(DESTDIR)$(DOCDIR)/lavinmq/changelog
	install -d -m 0750 $(DESTDIR)$(SHAREDSTATEDIR)/lavinmq

.PHONY: uninstall
uninstall:
	$(RM) $(DESTDIR)$(BINDIR)/lavinmq{,ctl,perf}
	$(RM) $(DESTDIR)$(MANDIR)/man1/lavinmq{,ctl,perf}.1
	$(RM) $(DESTDIR)$(SYSCONFDIR)/lavinmq/lavinmq.ini
	$(RM) $(DESTDIR)$(UNITDIR)/lavinmq.service
	$(RM) $(DESTDIR)$(SYSUSERSDIR)/lavinmq.conf
	$(RM) -r $(DESTDIR)$(DOCDIR)/lavinmq

.PHONY: rpm
rpm:
	rpmdev-setuptree
	git archive --prefix lavinmq/ --output ~/rpmbuild/SOURCES/lavinmq.tar.gz HEAD
	env version="$(shell ./packaging/rpm/rpm-version)" rpmbuild -bb packaging/rpm/lavinmq.spec

# Keeps the libgc tarball, as `make deps` fetches it for offline builds
.PHONY: clean
clean:
	$(RM) $(BINS) $(DOCS) $(MANPAGES) $(VIEW_TARGETS) ext/libgc.a
	$(MAKE) -C packaging/libgc clean

.PHONY: watch
watch:
	while true; do inotifywait -qqr -e modify -e create -e delete src/ && $(MAKE); done

.PHONY: views
views: $(VIEW_TARGETS)

.PHONY: watch-views
watch-views:
	while true; do $(MAKE) -q -s views || $(MAKE) views; sleep 0.5; done

static/%.html: views/%.shtml $(VIEW_PARTIALS) views/render.sh
	views/render.sh $< > $@

.PHONY: clean-views
clean-views:
	$(RM) $(VIEW_TARGETS)

.PHONY: optimize-assets
optimize-assets:
	npx svgo --multipass --pretty --indent 2 --recursive static/

node_modules/@playwright/test:
	npm install @playwright/test

.PHONY: test-frontend
test-frontend: node_modules/@playwright/test
	npx playwright install $(PLAYWRIGHT_INSTALL_FLAGS) $(if $(PLAYWRIGHT_BROWSER),$(sort chromium $(PLAYWRIGHT_BROWSER)))
	npx playwright test --config ./spec/frontend/playwright.config.js --reporter list $(if $(PLAYWRIGHT_BROWSER),--project=$(PLAYWRIGHT_BROWSER)) $(SPEC)
