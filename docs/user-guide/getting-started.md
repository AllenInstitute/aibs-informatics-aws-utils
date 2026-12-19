# Getting Started

This guide will help you get started with the AIBS Informatics AWS Utils library.

## Installation

### Using pip

```bash
pip install aibs-informatics-aws-utils
```

### Using uv

```bash
uv add aibs-informatics-aws-utils
```

### Pre-releases

Ahead of some releases, a pre-release such as `1.2.0a1` (alpha), `1.2.0b1` (beta) or `1.2.0rc1` (release candidate) is published to PyPI for early testing.
pip and uv never pick a pre-release unless you ask for one, so the commands above always install the newest final release.
To try a pre-release:

```bash
# A specific pre-release
pip install aibs-informatics-aws-utils==1.2.0a1

# The newest version, pre-releases included
pip install --pre --upgrade aibs-informatics-aws-utils
uv add --prerelease allow --upgrade-package aibs-informatics-aws-utils aibs-informatics-aws-utils
```

Without `--upgrade` (pip) or `--upgrade-package` (uv), an installed or locked final release is kept, because it already satisfies the requirement.

In a uv project, the following in `pyproject.toml` allows pre-releases for every resolve:

```toml
[tool.uv]
prerelease = "allow"
```

An existing `uv.lock` keeps its version until you run `uv lock --upgrade-package aibs-informatics-aws-utils`.

Pre-releases have no versioned docs of their own; the `dev` docs follow `main`.
Pin a final release for anything you depend on.

## Prerequisites

### AWS Credentials

This library requires valid AWS credentials to interact with AWS services. You can configure credentials using:

1. **Environment Variables**
   ```bash
   export AWS_ACCESS_KEY_ID=your_access_key
   export AWS_SECRET_ACCESS_KEY=your_secret_key
   export AWS_DEFAULT_REGION=us-west-2
   ```

2. **AWS Credentials File** (`~/.aws/credentials`)
   ```ini
   [default]
   aws_access_key_id = your_access_key
   aws_secret_access_key = your_secret_key
   ```

3. **IAM Roles** (recommended for EC2/Lambda/ECS)

## Basic Examples

### Working with S3

```python
from aibs_informatics_aws_utils.s3 import get_s3_client

# Get an S3 client
s3_client = get_s3_client()

# List buckets
response = s3_client.list_buckets()
for bucket in response['Buckets']:
    print(bucket['Name'])
```

### Working with ECR

```python
from aibs_informatics_aws_utils.ecr import get_ecr_client

# Get ECR client
ecr_client = get_ecr_client()

# List repositories
repos = ecr_client.describe_repositories()
```

### Working with Lambda

```python
from aibs_informatics_aws_utils.lambda_ import call_lambda_function_url

# Invoke a Lambda function
response = call_lambda_function_url(
    function_name="my-function",
    payload={"key": "value"}
)
```

## Next Steps

- Explore the [API Reference](../api/index.md) for detailed documentation
- Check the [Configuration Guide](configuration.md) for advanced setup options
- See the [Developer Guide](../developer/index.md) for contribution guidelines
