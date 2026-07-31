.PHONY: build test release clean help

GRADLEW := ./gradlew

help:
	@echo "Targets:"
	@echo "  build    - Compile, test, and assemble the project"
	@echo "  test     - Run unit tests"
	@echo "  dist     - Build the GitHub distribution zip (distZip)"
	@echo "  publish  - Publish artifacts to Maven Central"
	@echo "  clean    - Remove build outputs"

build:
	$(GRADLEW) build

test:
	$(GRADLEW) test

release: clean
	$(GRADLEW) jreleaserRelease

clean:
	$(GRADLEW) clean
