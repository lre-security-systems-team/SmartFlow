# Setup Python dependencies

Create Python virtual-env and activate it

```
	virtualenv path/to/env
	source path/to/env/bin/activate
```

Installing dependencies through requirements.txt

```
	path/to/env/bin/pip3 install -r requirements.txt
```
# Configuration

The parameters for the programs can be edited in smartflow/Data_Analysis/config.json

# Run scripts

Two scripts can be interesting to launch manually :
	- app.py (located in smartflow/Data_Analysis/app.py)
	- harvester.py (located in smartflow/data_collect/harvester.py)

Make sure that the virtual environment is activated.

## Run app.py

Running app.py is used to start the web application in debug mode.

```
	path/to/env/bin/python3 path/to/app.py
```

## Run harvester.py

Running harvester.py is used to retrieve sensor data from the origin server 
and save it in JSON format on the server hosting the web application 
and data processing algorithms.

It is preferable to launch it regularly in order to keep the data as up to date as possible.

```
	path/to/env/bin/python3 path/to/harvester.py
```
