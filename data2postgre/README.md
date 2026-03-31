# This repo is created for data migration to clickhouse.  
## From S3

### Using  
`python raw.py -f configs/raw/listings`
  
### All flags:  
#### -f, --file
- **Required**: Yes
- **Metavar**: `JOB_DEFINITION_FILE`
- **Description**: Job definition file in YAML format.

#### -cp, --database
- **Description**: Postgresql prefix of environ.
- **Required**: No
- **Default**: `aviv_task`

#### -mp, --s3_prefix
- **Description**: S3 prefix of credentials.
- **Required**: No
- **Default**: `s3_access_key`

## from postgresql
### set up
through: `sh setup.sh`  

### Using  
`python postgre.py -f configs/postgre/listings_actual`
  
### All flags:  
#### -f, --file
- **Required**: Yes
- **Metavar**: `JOB_DEFINITION_FILE`
- **Description**: Job definition file in YAML format.

#### -m, --mode
- **Description**: Mode of operation.
- **Choices**: 
  - `initial`
  - `incremental`
  - `backfill` (not supported yet)
- **Default**: `incremental`

#### -cp, --database
- **Description**: Postgresql prefix of environ.
- **Required**: No
- **Default**: `aviv_task`