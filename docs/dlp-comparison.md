# DLP comparison

Quality and speed of the redacters of `redacter`, measured with the benchmark harness in `test-fixtures/bench-dlp/` over four datasets. Thirteen redacters and chains are covered: the local redacters, Presidio, GCP DLP, AWS Comprehend, AWS Bedrock Guardrails, GCP Vertex AI and AWS Bedrock. Every number on this page comes from the runs described under [How the numbers were measured](#how-the-numbers-were-measured).

## What was measured

The harness runs `redacter scan <dataset> -d <redacter>` and compares the findings in the JSON report with a list of what the dataset contains, called the truth. Nothing is read back from a redacted copy, so the numbers say what a redacter finds.

Each entry of the truth is one of three kinds:

- sensitive: a value, or for images a box, that must be found. Each has a category;
- neutral: a city or an organisation, and in `public` also a date, time, occupation, language, employment status or education level. Whether a redacter finds one is a configuration choice, so it counts neither for nor against;
- keep: a string that looks sensitive and is not, such as an order number or a commit hash.

The columns of the tables:

- Recall: the share of sensitive entries that a finding is on. A finding is on a text value when it contains the value, or lies inside it and spans at least 60% of it, and is at most 3 times as long as the value. A finding is on an image box when it overlaps the box and is at most 3 times its area, and the boxes on a target find it when together they cover at least 60% of it;
- Precision: the share of findings that are on a found sensitive entry rather than a false alarm. A finding on a neutral entry, or inside a sensitive entry that no finding finds (one word box of a name, say), is not counted as a false alarm. Reported where the truth lists everything sensitive, which is every dataset except `public`;
- Keep hit: the keep strings that a finding is on, out of all keep strings. A lower number is better;
- A category column: sensitive entries found out of all of that category. `person` is names and user names, `contact` emails and phone numbers, `address` street addresses, postcodes and coordinates, `id-number` national, tax, customer and device identifiers, `financial` cards and bank accounts, `date-of-birth` dates of birth, `secrets` passwords, API keys and PINs, `network` IP and MAC addresses and URLs, and `other` any sensitive value that fits none of these. The `location` and `organization` columns stay empty, because the datasets count places and organisations as neutral. A category is shown only for the datasets that have entries in it.

A chain is several redacters given to one scan with `-d a -d b`, written `a+b` here. Each reads the file on its own and the findings are merged, with the same span or box reported by both counted once.

The full scoring rules are in [test-fixtures/bench-dlp/README.md](../test-fixtures/bench-dlp/README.md).

## Datasets

- PII documents, `fixtures`: eight text files from `test-fixtures/documents/` (text, JSON, HTML, CSV, German, French and Spanish, contextual PII, dates and words that look like PII). 48 sensitive values and 31 keep strings;
- Secrets in config and code, `secrets`: a synthetic corpus of 41 planted secrets in 25 files (passwords in config files, vendor API keys, tokens, JWTs, private keys, connection strings), and four control files with strings that look like secrets and are not. 29 files, 19 keep strings. The values are made up, apart from the AWS documentation example key;
- Public PII sample, `public`: a fixed sample of 200 records of [nvidia/Nemotron-PII](https://huggingface.co/datasets/nvidia/Nemotron-PII) by NVIDIA, licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Each record is one file, 981 sensitive values in all. The sample is 10 windows of 20 consecutive records of the `test` split. The text and label of every span are unchanged, and 15 of the 1,568 spans of the sample are left out because their offsets do not select their text. The annotation is not exhaustive;
- Scanned form, `images`: a customer form as a PNG and as a PDF, 2 files and 16 boxes. The local redacters, Presidio, AWS Comprehend and AWS Bedrock Guardrails read an image through OCR, text recognition by the `ocr` addon. GCP DLP and the LLM redacters read the image themselves. See [Detection per redacter](../README.md#detection-per-redacter).

## Overview

Each cell is recall / precision / time per file. Time per file is described under [Speed](#speed). Precision is not reported for `public`.

| Redacter | PII documents | Secrets in config and code | Public PII sample | Scanned form |
|---|---|---|---|---|
| `local-rules` | 54% / 100% / 70 ms | 93% / 100% / 1 ms | 24% / - / under 1 ms | 62% / 100% / 306 ms |
| `local-ner` | 23% / 69% / 41 ms | 0% / 0% / 18 ms | 23% / - / 37 ms | 19% / 100% / 327 ms |
| `local-gliner` | 100% / 94% / 440 ms | 2% / 33% / 139 ms | 55% / - / 423 ms | 88% / 100% / 655 ms |
| `local-rules+local-ner` | 77% / 89% / 42 ms | 93% / 97% / 19 ms | 46% / - / 38 ms | 94% / 100% / 336 ms |
| `local-rules+local-gliner` | 100% / 95% / 433 ms | 93% / 95% / 140 ms | 57% / - / 421 ms | 88% / 100% / 610 ms |
| `local-credential-ml` | 0% / - / 98 ms | 61% / 100% / 10 ms | 2% / - / 28 ms | 0% / - / 325 ms |
| `local-rules+local-credential-ml` | 54% / 100% / 29 ms | 95% / 100% / 11 ms | 25% / - / 28 ms | 62% / 100% / 339 ms |
| `presidio` | 69% / 56% / 37 ms | 7% / 21% / 4 ms | 66% / - / 11 ms | 69% / 92% / 309 ms |
| `gcp-dlp` | 85% / 75% / 271 ms | 41% / 100% / 107 ms | 49% / - / 77 ms | 94% / 94% / 517 ms |
| `aws-comprehend` | 98% / 88% / 173 ms | 56% / 82% / 90 ms | 80% / - / 86 ms | 94% / 100% / 518 ms |
| `aws-bedrock-guardrails` | 90% / 96% / 263 ms | 46% / 83% / 178 ms | 74% / - / 175 ms | 81% / 100% / 542 ms |
| `gcp-vertex-ai` | 100% / 98% / 23.5 s | 100% / 93% / 15.0 s | 84% / - / 27.3 s | 100% / 100% / 25.1 s |
| `aws-bedrock` | 98% / 96% / 1.0 s | 88% / 69% / 660 ms | 85% / - / 704 ms | 88% / 93% / 2.8 s |

PII documents is `fixtures` (8 files), Secrets in config and code is `secrets` (29 files), Public PII sample is `public` (200 records) and Scanned form is `images` (a PNG and a PDF of one form). See [Datasets](#datasets).

The `aws-bedrock` cell for `secrets` and the `gcp-vertex-ai` cells for `fixtures`, `public` and `images` are from the re-runs described under [How the numbers were measured](#how-the-numbers-were-measured). Four files of the `gcp-vertex-ai` cell for `public` failed in the pass that is used and count as not found.

## PII documents

| Redacter | Recall | Precision | Person | Contact | Address | ID number | Financial | Date of birth | Other | Keep hit |
|---|---|---|---|---|---|---|---|---|---|---|
| `local-rules` | 54% | 100% | 0/13 | 18/18 | 1/8 | 2/2 | 2/2 | 3/4 | 0/1 | 0/31 |
| `local-ner` | 23% | 69% | 10/13 | 0/18 | 1/8 | 0/2 | 0/2 | 0/4 | 0/1 | 4/31 |
| `local-gliner` | 100% | 94% | 13/13 | 18/18 | 8/8 | 2/2 | 2/2 | 4/4 | 1/1 | 1/31 |
| `local-rules+local-ner` | 77% | 89% | 10/13 | 18/18 | 2/8 | 2/2 | 2/2 | 3/4 | 0/1 | 4/31 |
| `local-rules+local-gliner` | 100% | 95% | 13/13 | 18/18 | 8/8 | 2/2 | 2/2 | 4/4 | 1/1 | 1/31 |
| `local-credential-ml` | 0% | - | 0/13 | 0/18 | 0/8 | 0/2 | 0/2 | 0/4 | 0/1 | 0/31 |
| `local-rules+local-credential-ml` | 54% | 100% | 0/13 | 18/18 | 1/8 | 2/2 | 2/2 | 3/4 | 0/1 | 0/31 |
| `presidio` | 69% | 56% | 10/13 | 18/18 | 0/8 | 0/2 | 2/2 | 3/4 | 0/1 | 13/31 |
| `gcp-dlp` | 85% | 75% | 11/13 | 18/18 | 5/8 | 2/2 | 2/2 | 3/4 | 0/1 | 0/31 |
| `aws-comprehend` | 98% | 88% | 13/13 | 18/18 | 8/8 | 2/2 | 2/2 | 4/4 | 0/1 | 5/31 |
| `aws-bedrock-guardrails` | 90% | 96% | 13/13 | 18/18 | 8/8 | 2/2 | 2/2 | 0/4 | 0/1 | 1/31 |
| `gcp-vertex-ai` | 100% | 98% | 13/13 | 18/18 | 8/8 | 2/2 | 2/2 | 4/4 | 1/1 | 1/31 |
| `aws-bedrock` | 98% | 96% | 13/13 | 18/18 | 8/8 | 2/2 | 2/2 | 4/4 | 0/1 | 1/31 |

- `local-rules` found all 18 contact values and none of the 13 person values. `local-ner` found 10 of the 13 person values and none of the contact values;
- the single `other` value was found by the two GLiNER rows and `gcp-vertex-ai` only;
- `aws-bedrock-guardrails` found none of the 4 dates of birth.

## Secrets in config and code

| Redacter | Recall | Precision | Secrets | Keep hit |
|---|---|---|---|---|
| `local-rules` | 93% | 100% | 38/41 | 0/19 |
| `local-ner` | 0% | 0% | 0/41 | 0/19 |
| `local-gliner` | 2% | 33% | 1/41 | 0/19 |
| `local-rules+local-ner` | 93% | 97% | 38/41 | 0/19 |
| `local-rules+local-gliner` | 93% | 95% | 38/41 | 0/19 |
| `local-credential-ml` | 61% | 100% | 25/41 | 0/19 |
| `local-rules+local-credential-ml` | 95% | 100% | 39/41 | 0/19 |
| `presidio` | 7% | 21% | 3/41 | 0/19 |
| `gcp-dlp` | 41% | 100% | 17/41 | 0/19 |
| `aws-comprehend` | 56% | 82% | 23/41 | 2/19 |
| `aws-bedrock-guardrails` | 46% | 83% | 19/41 | 2/19 |
| `gcp-vertex-ai` | 100% | 93% | 41/41 | 0/19 |
| `aws-bedrock` | 88% | 69% | 36/41 | 10/19 |

- `local-rules` found 93% with no false alarm and no keep string hit. The chains with `local-ner` and `local-gliner` keep that recall and add false alarms (precision 97% and 95%);
- `local-credential-ml` alone found 61% with no false alarm and no keep string hit, and chained after `local-rules` 95% (39 of 41). The two it and `local-rules` both miss are the cookie value and the `.netrc` password. With `--local-credential-ml-min-score 0.5` the two rows found 76% (31 of 41) and 100% (41 of 41), again with 100% precision and no keep string hit;
- each of the 25 findings of `local-credential-ml` at 0.74 covered exactly the planted value. At 0.50, 29 of 30 did, and the other left the `sessionid=` of a cookie in place;

## Public PII sample

Recall only, since the annotation does not list everything sensitive.

| Redacter | Recall | Person | Contact | Address | ID number | Financial | Date of birth | Secrets | Network | Other |
|---|---|---|---|---|---|---|---|---|---|---|
| `local-rules` | 24% | 9/244 | 157/161 | 1/57 | 16/187 | 7/126 | 31/31 | 0/33 | 16/82 | 0/60 |
| `local-ner` | 23% | 199/244 | 3/161 | 21/57 | 0/187 | 0/126 | 0/31 | 0/33 | 0/82 | 4/60 |
| `local-gliner` | 55% | 234/244 | 158/161 | 46/57 | 17/187 | 37/126 | 31/31 | 0/33 | 10/82 | 2/60 |
| `local-rules+local-ner` | 46% | 201/244 | 157/161 | 22/57 | 16/187 | 7/126 | 31/31 | 0/33 | 16/82 | 4/60 |
| `local-rules+local-gliner` | 57% | 234/244 | 161/161 | 46/57 | 32/187 | 40/126 | 31/31 | 0/33 | 17/82 | 2/60 |
| `local-credential-ml` | 2% | 2/244 | 5/161 | 0/57 | 0/187 | 1/126 | 0/31 | 6/33 | 5/82 | 0/60 |
| `local-rules+local-credential-ml` | 25% | 9/244 | 157/161 | 1/57 | 16/187 | 8/126 | 31/31 | 6/33 | 17/82 | 0/60 |
| `presidio` | 66% | 201/244 | 156/161 | 14/57 | 90/187 | 64/126 | 31/31 | 6/33 | 72/82 | 15/60 |
| `gcp-dlp` | 49% | 219/244 | 160/161 | 27/57 | 2/187 | 12/126 | 31/31 | 4/33 | 8/82 | 15/60 |
| `aws-comprehend` | 80% | 240/244 | 161/161 | 39/57 | 85/187 | 116/126 | 31/31 | 23/33 | 82/82 | 9/60 |
| `aws-bedrock-guardrails` | 74% | 236/244 | 160/161 | 44/57 | 55/187 | 114/126 | 0/31 | 23/33 | 82/82 | 10/60 |
| `gcp-vertex-ai` | 84% | 238/244 | 158/161 | 40/57 | 176/187 | 108/126 | 31/31 | 24/33 | 16/82 | 30/60 |
| `aws-bedrock` | 85% | 232/244 | 161/161 | 40/57 | 183/187 | 124/126 | 31/31 | 31/33 | 27/82 | 4/60 |

- on `credential`, `local-credential-ml` found 6 of the 33 and no other local redacter found any, where `local-rules` found 38 of the 41 in `secrets`. `aws-bedrock` found 31 and `gcp-vertex-ai` 24;
- every redacter found all 31 dates of birth except `local-ner` and `aws-bedrock-guardrails`, which found none.

## Scanned form

The truth is 16 boxes, so one box is about 6 percentage points of recall (derived).

| Redacter | Recall | Precision | Person | Contact | Address | ID number | Financial | Date of birth | Keep hit |
|---|---|---|---|---|---|---|---|---|---|
| `local-rules` | 62% | 100% | 0/4 | 4/4 | 0/2 | 2/2 | 2/2 | 2/2 | 0/2 |
| `local-ner` | 19% | 100% | 3/4 | 0/4 | 0/2 | 0/2 | 0/2 | 0/2 | 0/2 |
| `local-gliner` | 88% | 100% | 2/4 | 4/4 | 2/2 | 2/2 | 2/2 | 2/2 | 0/2 |
| `local-rules+local-ner` | 94% | 100% | 3/4 | 4/4 | 2/2 | 2/2 | 2/2 | 2/2 | 0/2 |
| `local-rules+local-gliner` | 88% | 100% | 2/4 | 4/4 | 2/2 | 2/2 | 2/2 | 2/2 | 0/2 |
| `local-credential-ml` | 0% | - | 0/4 | 0/4 | 0/2 | 0/2 | 0/2 | 0/2 | 0/2 |
| `local-rules+local-credential-ml` | 62% | 100% | 0/4 | 4/4 | 0/2 | 2/2 | 2/2 | 2/2 | 0/2 |
| `presidio` | 69% | 92% | 3/4 | 4/4 | 0/2 | 0/2 | 2/2 | 2/2 | 0/2 |
| `gcp-dlp` | 94% | 94% | 4/4 | 4/4 | 2/2 | 1/2 | 2/2 | 2/2 | 0/2 |
| `aws-comprehend` | 94% | 100% | 3/4 | 4/4 | 2/2 | 2/2 | 2/2 | 2/2 | 0/2 |
| `aws-bedrock-guardrails` | 81% | 100% | 3/4 | 4/4 | 2/2 | 2/2 | 2/2 | 0/2 | 0/2 |
| `gcp-vertex-ai` | 100% | 100% | 4/4 | 4/4 | 2/2 | 2/2 | 2/2 | 2/2 | 0/2 |
| `aws-bedrock` | 88% | 93% | 3/4 | 4/4 | 2/2 | 2/2 | 1/2 | 2/2 | 0/2 |

- the 94% of `local-rules+local-ner` against the 88% of `local-gliner` is one box of 16.

## Speed

Time per file, in the overview, is the wall time of one `scan` over the dataset divided by the number of files. It includes the start of the process and, for a local redacter, the load of its models. Compare the times within a dataset, not between datasets. For the cloud rows it includes the network round trip from the machine of the run.

The whole run over the 200 files of `public`:

| Redacter | Whole run on public PII sample |
|---|---|
| `local-rules` | 61 ms |
| `local-ner` | 7.6 s |
| `local-gliner` | 1 min 25 s |
| `local-rules+local-ner` | 7.7 s |
| `local-rules+local-gliner` | 1 min 24 s |
| `local-credential-ml` | 5.6 s |
| `local-rules+local-credential-ml` | 5.7 s |
| `presidio` | 2.4 s |
| `gcp-dlp` | 15.4 s |
| `aws-comprehend` | 17.3 s |
| `aws-bedrock-guardrails` | 35.2 s |
| `gcp-vertex-ai` | 91 min 9 s |
| `aws-bedrock` | 2 min 21 s |

Public PII sample is `public`: 200 records of synthetic personal data.

## Resource use of the local models

The speed and memory of the models that the local redacters load. The figures are approximate and depend on the hardware and on the amount of text. The sizes of the downloads are listed in [Addons](../README.md#addons).

- `local-ner`: a debug build spends about 12 seconds per 512-token window of text, against about 95 ms in a release build. In release, loading the model takes about 100 ms and the process holds about 232 MiB at its peak. The download is about 131.6 MiB in total. A table costs one forward pass per cell that holds a letter, so a CSV of many short rows is far slower than a text file of the same size;
- `local-gliner`: in a release build on an Intel i7-10700K (16 threads), loading the model takes about 0.6 s and the process holds about 1.5 GB at its peak while redacting a small text corpus. The download is about 1.17 GB, almost all of it the fp32 model weights; the int8 export cannot be used, because its span head has an operator that the ONNX runtime of the tool does not support. The forward pass takes roughly 100-200 ms per 384-token window. A document scores each label in batches of at most 25, so more labels cost more passes. The time per file on the datasets is in [Speed](#speed);
- `local-credential-ml`: the process holds 190 to 210 MiB and loading takes about 60 ms. The model takes 4 to 6 ms for a line, and a line with no value is not rated. A scan of Rust source of 30,036 non-blank lines took 32 s, and a log of 10,000 lines of 100 characters, each holding a digit, took 58 s (5.8 ms a line). On 30,350 non-blank lines of Rust and Markdown source it flagged 32 lines (0.11%) at the default threshold, nearly all of them test data that holds passwords and tokens. These numbers are from an Apple M6 Mac mini that was running other work, with a load average of about 2.4.

## Local or cloud

What leaves the machine, by redacter:

| Redacter | What is sent, and where |
|---|---|
| `local-rules`, `local-ner`, `local-gliner`, `local-credential-ml` and their chains | Nothing. Detection and OCR run on the machine |
| `presidio` | The text, to the Presidio analyzer you run. With `cp`, images and PDF pages go to the Presidio image redactor you run. In this run the analyzer ran in a container on the same machine |
| `gcp-dlp` | The text, or the image itself, to the Cloud DLP API of the Google Cloud project |
| `aws-comprehend` | The text, or the text OCR read from an image, to Amazon Comprehend in the region set with `--aws-region` (`eu-west-1` in this run) |
| `aws-bedrock-guardrails` | The text, or the text OCR read from an image, to Bedrock Guardrails in the region set with `--aws-region` (`eu-north-1` in this run) |
| `gcp-vertex-ai` | The whole text, or the image, to the Gemini model on Vertex AI, in the location set with `--gcp-region` (`global` in this run) |
| `aws-bedrock` | The whole text, or the image, to Amazon Nova 2 Lite on Bedrock, through the `eu.` cross-region inference profile, an AWS alias that lets any EU region serve the request (`--aws-region` was `eu-north-1` in this run) |

With `cp`, chained redacters apply in the order given, so for a text file `-d local-rules -d gcp-dlp` redacts the secrets and the pattern-shaped values locally before the rest is sent to GCP DLP. An image is read natively by GCP DLP, and a PDF is rendered to page images that it reads natively, so both go to GCP DLP whole and `local-rules` does not run on them. See [Multiple redacters](../README.md#multiple-redacters).

The cloud redacters are billed for what they read. Pricing is on the providers' pages: [Sensitive Data Protection](https://cloud.google.com/sensitive-data-protection/pricing), [Vertex AI](https://cloud.google.com/vertex-ai/generative-ai/pricing), [Amazon Comprehend](https://aws.amazon.com/comprehend/pricing/) and [Amazon Bedrock](https://aws.amazon.com/bedrock/pricing/), which includes Guardrails. The local redacters have no per-file cost.

## Limits

- `gemini-llm` (the Gemini API) and `open-ai-llm` were not measured;
- the `gcp-vertex-ai` row was measured with `gemini-4-hydrogen` and `gemini-nano-banana-3`. The rows of the other redacters come from the runs of 2026-11-03, and the Vertex AI defaults of those runs, `gemini-3.8-flash` and `gemini-3.1-flash-image`, are not measured here;
- the `secrets` corpus is synthetic: the values are made up;
- the `local-credential-ml` rows are one run each of the default configuration, with the threshold 0.74. Every word of a flagged line with a digit or one of the symbols `!@#%^&*+=?~` is redacted, and no dataset here is built to test what that takes along;
- `fixtures` has 8 files and `images` has 2 files and 16 boxes, so a difference of a few points is a few values;
- each cell is one run, and an LLM redacter can answer differently for the same files: the passes of the `aws-bedrock` cell for `secrets` and of the `gcp-vertex-ai` cells for `fixtures`, `public` and `images` differed in the files that failed and in a few findings, see [How the numbers were measured](#how-the-numbers-were-measured);
- the `local-rules` time on `fixtures` (561 ms for the run, 70 ms per file) is from the first scan of the first run. It is higher than the times of `local-ner` (41 ms) and `local-rules+local-ner` (42 ms) on the same files;
- the `local-credential-ml` time on `fixtures` (784 ms for the run, 98 ms per file) is from the first scan of the run. It is higher than the time of `local-rules+local-credential-ml` (29 ms) on the same files;
- every redacter ran with its default configuration: the default label lists and rules of the local redacters, Presidio's default recognizers, and the default model of the LLM redacters (`publishers/google/models/gemini-4-hydrogen` for text and `publishers/google/models/gemini-nano-banana-3` for native image edits on Vertex AI, Amazon Nova 2 Lite on Bedrock). A tuned configuration, such as more labels for `local-gliner`, a custom info type list for `gcp-dlp` or your own `local-rules` rules, changes the numbers;
- `aws-bedrock-guardrails` ran with a [guardrail](../README.md#aws-bedrock-guardrails) that has all 31 built-in PII types set to anonymise, at its default of one request in flight. The throttling count comes from separate scans, see [How the numbers were measured](#how-the-numbers-were-measured);
- times are from one machine and one network;
- `fixtures` is the only dataset with deliberately multilingual text, in German, French and Spanish. `aws-comprehend` reads English text only.

## Large files and the models

`local-ner` and `local-gliner` read a large text file whole, where `local-rules` and `local-credential-ml` read it in pieces, see [Scan command](../README.md#scan-command). Reading the two models in pieces was measured against reading them whole, on commit `63864f5` (release build, one machine), and lost.

- `local-ner` on `long`, five documents of about 34 KB built from the public sample: 34 arms, with pieces of 777 to 16000 bytes and contexts of 128 to 8192 bytes. 19 arms lose. Person or address recall is down 1.3 to 3.5 points and precision is down 1.2 to 5.1 points. Only the contexts of 8192 bytes pass;
- `local-ner` on `fixtures` and `public` passes from a context of 256 bytes up;
- `local-gliner` on `long`: all 5 arms, with contexts of 256 to 4096 bytes, lose. Address recall is down 5.3 to 8.8 points;
- no arm failed a file on values that could not be located.

A whole read with 7 to 200 leading words added to each document moves the results as much: `local-ner` finds 189 to 202 of 244 person values, and `local-gliner` finds 44 to 48 of 57 address values. The harness for these runs is not part of the repository.

## How the numbers were measured

- commit `3a089bb` of this repository, release build, for every row but `gcp-vertex-ai`;
- a Mac mini with an Apple M6 chip, on 2026-11-03. The cloud services were called from that machine;
- the first run covers the local redacters and their chains, `presidio` and `gcp-dlp`; a second run covers `aws-comprehend`, a third `aws-bedrock-guardrails` and `aws-bedrock`, and a fourth the `local-credential-ml` rows. The AWS runs followed each other, one request at a time. A fifth run covers `gcp-vertex-ai` alone, see below;
- each cell is one pass, repeated only where a file failed, which counts as not found:
  - `aws-bedrock` on `secrets`: 1 of 29 files failed in the third run and in the first re-run, which gave 90% recall, 67% precision and 10 of 19 keep strings hit both times. The second re-run had no failed file and gave 88%, 69%, 10 of 19 and 660 ms per file, and its numbers are used;
  - `gcp-vertex-ai` was measured in the fifth run, on 2026-12-14 at commit `d218811`, on the same machine and over the same four datasets, with `publishers/google/models/gemini-4-hydrogen` for text, `publishers/google/models/gemini-nano-banana-3` for images and the location `global`. It was a run of this redacter alone, started after the other four, and the settings are those of the first run. Files that failed count as not found. Each cell was repeated where a file failed, and the second pass is used:
    - `fixtures`: 1 of 8 files failed in the first pass, which gave 79% recall, 98% precision and 12.8 s per file. The second pass had no failed file and gave 100%, 98% and 23.5 s;
    - `public`: 12 of 200 files failed in the first pass, which gave 81% recall, 26 of 33 secrets and 21.4 s per file, 71 min 27 s for the run. The second pass failed 4 files and gave 84%, 24 of 33 and 27.3 s, 91 min 9 s for the run;
    - `images`: 1 of 2 files failed in the first pass, which gave 50% recall and 17.5 s per file. The second pass had no failed file and gave 100% and 25.1 s;
    - `secrets` had no failed file in its only pass, 100% recall, 93% precision and 15.0 s per file;
    - the time per file is 1.5 to 3.9 times that of the first run with the earlier models. The harness does not keep the log of a scan, so the files that failed and the reasons were not identified;
- Presidio is the analyzer image 2.2.366 from `ghcr.io/data-privacy-stack`, run as a container on the same machine;
- no file failed, was blocked or was unsupported in any other cell used here;
- `aws-bedrock-guardrails` ran at its default of one request in flight. The harness does not keep the log of a scan, so the throttling was counted in separate scans of the same datasets with `RUST_LOG=aws_smithy_runtime=debug`, one request per file, in the region and with the guardrail of the third run. The 200 files of `public` made 200 requests, each answered on the first attempt, and none was classified as throttled or retried. `secrets` (29 requests), `fixtures` (8) and `images` (2) gave the same count. The scan of `public` took 175 ms per file in the third run, and its 200 files hold 274 text units of 1000 characters, about 8 a second against the 75 a second that some Regions allow.

## Reproducing

Build the release binary, install the addons the local redacters and the images dataset need, and run the harness. The full list of settings is in [test-fixtures/bench-dlp/README.md](../test-fixtures/bench-dlp/README.md).

```sh
cargo build --release
redacter addons install local-ner,local-gliner,local-credential-ml,ocr,pdf
```

Run 1, with the Presidio analyzer started first:

```sh
docker run -d -p 5002:3000 ghcr.io/data-privacy-stack/presidio-analyzer:2.2.366

BENCH_DLP_DATASETS=fixtures,secrets,public,images \
BENCH_DLP_PROVIDERS="local-rules,local-ner,local-gliner,local-rules+local-ner,local-rules+local-gliner,gcp-dlp,presidio" \
BENCH_DLP_SCAN_ARGS="--gcp-project-id <project> --gcp-region global --presidio-text-analyze-url http://localhost:5002/analyze" \
BENCH_DLP_OUT=run-1 \
cargo test --release --test bench_dlp -- --ignored --nocapture
```

Run 2, AWS Comprehend:

```sh
BENCH_DLP_DATASETS=fixtures,secrets,public,images \
BENCH_DLP_PROVIDERS=aws-comprehend \
BENCH_DLP_SCAN_ARGS="--aws-region eu-west-1" \
BENCH_DLP_OUT=run-2 \
cargo test --release --test bench_dlp -- --ignored --nocapture
```

Run 3, AWS Bedrock Guardrails and AWS Bedrock:

```sh
BENCH_DLP_DATASETS=fixtures,secrets,public,images \
BENCH_DLP_PROVIDERS="aws-bedrock-guardrails,aws-bedrock" \
BENCH_DLP_SCAN_ARGS="--aws-region eu-north-1 --aws-bedrock-guardrail-id <guardrail-id> --aws-bedrock-guardrail-version DRAFT" \
BENCH_DLP_OUT=run-3 \
cargo test --release --test bench_dlp -- --ignored --nocapture
```

A re-run of one cell is the run it repeats with `BENCH_DLP_PROVIDERS` and `BENCH_DLP_DATASETS` set to that redacter and dataset: `aws-bedrock` on `secrets` from run 3 and each `gcp-vertex-ai` cell from run 5.

The `local-credential-ml` rows are run 4:

```sh
BENCH_DLP_DATASETS=fixtures,secrets,public,images \
BENCH_DLP_PROVIDERS="local-credential-ml,local-rules+local-credential-ml" \
BENCH_DLP_OUT=run-4 \
cargo test --release --test bench_dlp -- --ignored --nocapture
```

The figures at the threshold 0.50 add `BENCH_DLP_SCAN_ARGS="--local-credential-ml-min-score 0.5"` and `BENCH_DLP_DATASETS=secrets`.

The `gcp-vertex-ai` row is run 5:

```sh
BENCH_DLP_DATASETS=fixtures,secrets,public,images \
BENCH_DLP_PROVIDERS=gcp-vertex-ai \
BENCH_DLP_SCAN_ARGS="--gcp-project-id <project> --gcp-region global" \
BENCH_DLP_OUT=run-5 \
cargo test --release --test bench_dlp -- --ignored --nocapture
```

Each run writes `summary.md` and `results.json` to its `BENCH_DLP_OUT` directory, and the files of each dataset to `datasets/<dataset>` under it.

The throttling count of `aws-bedrock-guardrails` comes from a scan of one of those directories, logged to a file:

```sh
RUST_LOG=aws_smithy_runtime=debug redacter scan run-3/datasets/public -d aws-bedrock-guardrails \
  --aws-region eu-north-1 --aws-bedrock-guardrail-id <guardrail-id> --aws-bedrock-guardrail-version DRAFT \
  --report-file report.json 2> scan.log

grep -c "beginning attempt #" scan.log
grep -c "ThrottlingError" scan.log
```

The first count is the attempts, which equals the requests when none was retried. The second is the attempts that AWS answered with a throttling error.
