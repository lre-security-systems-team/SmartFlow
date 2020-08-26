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

# Run the web application online

The application is hosted on a linux server using: 
	- gunicorn for WSGI HTTP server
	- Nginx for web server/proxy
	- supervisor to facilitate server management

If the set-up for the deployment of the application with supervisor 
is not completed go to :

```
	## Set-up and configure the web application
```

## Allow http/tcp trafic on the server

Opens the port for http/tcp trafic

```
	sudo ufw allow http/tcp
```

Be sure that ufw is enabled

```
	sudo ufw enable
```

## Control of supervisor for the application

Reload the application

```
	sudo supervisorctl reload
```

Start the host for the application

```
	sudo supervisorctl start
```

Stop the host for the application

```
	sudo supervisorctl restart
```

Restart the host for the application

```
	sudo supervisorctl restart
```

To show the list of command of the supervisor

```
	sudo supervisorctl help
```

## Restart Nginx 

If the web server needs to be restarted

```
	sudo systemctl restart nginx
```

## Set-up and configure the web application

For more details on how to set-up and configure the server to host the web application, see this tutorial :

```
	https://www.youtube.com/watch?v=goToXTC96Co
```