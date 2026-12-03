# Services

The long-running StreamWright processes, set up for the example jobs in [`../examples`](../examples/). They are
examples to run locally and copy from, not production settings.

| Folder | Runs | Shows |
|---|---|---|
| [`serve/`](serve/) | `streamwright serve`, `streamwright worker` | the Google Ads example jobs as a REST API: API keys and claims, one file per network (`include`), responses, downloads, Swagger UI, metrics |

`streamwright validate services` checks it, with every job serve lists, without the environment. The console (a page
over many clients' job state) is its own package: [streamwright-console](https://github.com/karthick-jaganathan/streamwright-console).
