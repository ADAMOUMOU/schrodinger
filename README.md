# schrodinger - A python ingester with anime girls.

```
                  ▓▓▓▓▓▓█▓▓░ ░              ▓▓█▓▓▓▓█▓▓▓▒▒░▒▓▓▒                    ░▒▒░░      
              ░   █▓▓▓▓▓▓▓█▓▓▒               █▓█▓▓▓▓▓▓▓▓▓▓▓▓▓▓█▒▒▓▓                 ▒▓▒      
              ▓░  ▓▓▓▓▓▓▓▓▓▓▓▓▓▒░             ██▓▓▓▓▓▓▓▓▓▓▓█▓ ▒▓▓                            
              ▓▓▒ ░█▓█▓▓▓▓▓▓▓▓▓██▓             ▓▓██▓▓▓▓▓▓▓▓▓▒█▒                 ▒            
              ▓▓▓▒ ░▒░░░░▒▓▓▓▓▓▒▒▒▓           ░ ▓▓█▓▓▓▓▓▓▓█▓▓    ░▒        ░▒░  ░▒▒          
              ▓▓▒▒▓            ▓▓▒░▓ ░ ░▒▒░░     ▓▓▓▓▓▓▓▓▓▓▒░  ░▒▒▓        ▒▒░  ░▓▓          
             ░▓▓▓▓                █▓▓▓▓▓▓▓▓▓▓▓▓█▓░▓▓▓▓▓▓▓▓▓▓░▓▓▒▓█▓░▓█           ▓█  ░       
             ▓▓▓█     ▒▒▒          ░▓▓▓▓█▓▓▓▓▓▓█▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓███▓██▒░░ ░ ░░  ░█▒░▓        
             ▒░▒▓    ▒▒▒▒       ░   ░▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓█░░░▒▒▒░░░ ▒▓█▓▓        
             ▒▓█▒   ░▒▒▒▒       ▒░   ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓  ░░▒▒▒▒▒▓█ ██▓▓░        
              ▒▓█▓   ▒▓▒▒▒ ▒▒       ▓▓▓█▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓  ▒▓▒▓▒▒░ ▓▓▓▓█         
▓ ▒░           ▒█▓█░ ▒████ █▓▒░ ░░░ ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓        ▓▓▓▓▓░         
████▓▓          ▓▓█▓▓░████▓ █▒░░░▒▒ ▒▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▒   ▓      
▓▓▓█▓▓░          ▓▓▓█▓██████  ▒▒▒▒▓ ▒▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓  ░▓▒      
 █████▓           █▓▓▓▓▓███▓█  ▒▒▒  ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▒  ▓▓▓░      
▓▓▓▓█▓█░          ▒▓▓▓▓▓▓▓▒▒██▓   ▒▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓░ ▓▓▓▓▓       
```

## Introduction
The schrodinger's cat experiment explains the case of Mai Sakurajima in the anime Rascal Does Not Dream of Bunny Girl Senpai, for whom the existence has been forgotten by everyone around her until someone choosed to acknowledge her. Just like Mai, the dataset remains invisible until schrodinger processes them.


## Installation
```bash
git clone https://github.com/adamoumou/schrodinger.git

pip install -r requirements.txt

apt install unrar       # Linux
brew install rar        # macOS
```

## Configuration
The `config.yaml` at the root file allows you to configure schrodinger before
launching it, here is an example:
```yaml
elasticsearch:
  url: "https://localhost:9200"         # elasticsearch server
  basic_auth:
    user: "elastic"                     # username
    password: "ton_mot_de_passe"
  verify_certs: false                   # true en production
  timeout: 60

defaults:
  mode: file                            # file (parallèle) | chunk (séquentiel)
  workers: 4                            # nb of parallel workers
  chunk_size: 8000                      # chunks of a file to load at once
  bulk_size: 500
  null_values:                          # values to be considered as null in datasets
    - ""
    - "null"
    - "n/a"
    - "-"
```

## Usage
### 1. Folder analysis with dry-run 

`python -m pipeline dry-run ./dataset/`
Browses recursively a folder, detects format/encodings and creates one YAML file for every identical file structure:
```
./dataset/
└── .schrod/            <- new folder after dry-run
    ├── users.yaml      <- to complete
    └── logs.yaml       <- to complete
```

### 2. Complete the YAML
Some field will be required in order to start ingestion.
```yaml
dataset: contacts
target_index: leaks_contacts

dedup_fields: [email, phone]   # champs qui définissent un doublon

field_mapping:
  col_0:
    target: email
    type: string
    semantic: email
    es_type: keyword
    required: false
```

### 3. Ingestion
`python -m pipeline ingest /data/exports/`
Available options:
| Option  | Description |
| :---------------: | :--------------: |
| ` --schema path/to/schema.yaml`  | Forces a specific scheme |
| ` --index-fallback idx`  | Fallback elasticsearch index if not resolved |
| ` --workers N` | Overloads the number of workers |
| ` --chunk-size N` | Overloads the chunk size |
| `--config path/to/config.yaml` | Path to config.yaml |

## Deep dive into the pipeline
```
[01 · Discovery]         Recursive walk, streaming extraction of archives
  │                      (supports: tar.gz / zip / rar / bz2 / xz / zst)
  ▼
[02 · Source Registry]   Saving ES index into _sources
  │                      
  ▼
[03 · Detectors]         Formation detection (magic bytes + extension)
  │                      Encoding detection (charset-normalizer)
  │                      CSV sep detector (sniffer)
  ▼
[04 · Readers]           Streaming reading by chunks of N records
  │                      (csv_reader / json_reader / ndjson_reader / txt_reader)
  ▼
[05 · Mapper]            Fields rename, casting of types
  │                      Normalized null values, required fields checked
  ▼
[06 · Deduplicator]      Bloom filter (in RAM, w/ ES request)
  │                      deterministic _id SHA1 → global dedup handled by ES
  ▼
[07 · Validator]         Pydantic v2, optionnal
  │                      soft : indexes them + _valid=false
  │                      strict : rejected into _errors
  ▼
[08 · Indexer]           parallel_bulk, exponentiel retry
                         refresh=false in ingestion
```

## YAML field reference
```yaml
dataset: nom_du_dataset          # source name
target_index: leaks_contacts     # target ES index

dedup_fields: [email, phone]     # field that defines a dup
                                 # [] = no dedup, random _id

performance:
  mode: file                     # file = parallel
                                 # chunk = sequential
  workers: 4
  chunk_size: 8000               # records/chunks in memory
  extra_nulls: ["\\N", "0000"]   # support for extra null values → null

validation:
  enabled: false
  mode: soft                     # soft = indexe + _valid:false
                                 # strict = rejects into _errors

csv_options:
  has_header: true
  delimiter: ";"
  encoding: latin-1
```

```yaml
field_mapping:
  nom_colonne_source:
    target: nom_dans_es
    type: string                  # string | integer | float | date | boolean
    semantic: email               # email | password | phone | username
                                  # name | address | ip | url | ~
    es_type: keyword              # keyword | text | integer | float | date
                                  # boolean | ip | name | email | password
                                  # phone | address | url | stored_only
    required: false
    skip: false                   # true = ignore field
    default: null
    transform:                    # transforms to apply (same order)
      - strip
      - lower                     # strip | lower | upper | capitalize
    format: "%Y-%m-%d"            # for date type
    on_plaintext: reject          # if semantic = password
                                  # reject | warn | hash_sha256 | allow
    default_region: "FR"          # if semantic = phone
    pattern: "^[a-z0-9_]+$"       # custom validation regex
    source_column: 0              # numerical idx if no header
```

