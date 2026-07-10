set dotenv-load

default: 
	@just --list

sync:
	uv sync --extra dev

lint:
	uv run ruff check src/ 

fmt-check:
	uv run ruff format --check src/

fmt:
	uv run ruff format src/

check: lint fmt-check

build tag="pubsub:latest":
	docker buildx build --no-cache --platform=linux/amd64 -t {{tag}} .

# Run the container locally with your Application Default Credentials mounted.
# Override adc=/path/to/creds.json if your ADC lives elsewhere.
run tag="pubsub:latest" adc="${HOME}/.config/gcloud/application_default_credentials.json":
	docker run -d --name pubsub-mcp -p 8092:8092 \
		-v "{{adc}}:/tmp/adc.json:ro" \
		-e GOOGLE_APPLICATION_CREDENTIALS=/tmp/adc.json \
		-e ENV=local \
		-e GOOGLE_CLOUD_PROJECT \
		{{tag}}
