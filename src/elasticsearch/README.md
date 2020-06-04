Basic example how to export data from iBat Elasticsearch indices.

## Setup Python dependencies

Create Python virtual-env and install dependencies

```
	mkdir ~/python-env
	cd ~/python-env
	virtualenv elasticsearch
	source ~/python-env/elasticsearch/bin/activate
	pip install elasticsearch
```

# Configuration

Edit SERVER, LOGIN and PASSWORD variables a top of the script.

## Run scripts

Load Python virtual-env if not already done

```
	source ~/python-env/elasticsearch/bin/activate
```

Launch import

```
	python ./export.py
```
