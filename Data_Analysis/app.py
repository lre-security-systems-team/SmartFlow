# -*- coding:utf-8 -*-

import config as cfg

import json
import sys
from os import path
import importlib.util
from pandas import DataFrame, read_json
from flask import Flask, render_template, request, redirect
from re import search
from elasticsearch import exceptions
import re
import analyser as an


CUR_PATH = path.dirname(__file__)
PATH_TO_HARVESTER = path.join(CUR_PATH, '../data_collect/harvester.py')
PATH_TO_RULES = path.join(CUR_PATH, "rules.json")
with open(PATH_TO_RULES, 'r') as r_file:
    rules_file = json.load(r_file)
r_file.close()


# Import harvester.py thanks to importlib.util and sys
spec = importlib.util.spec_from_file_location('harvester', PATH_TO_HARVESTER)
ha = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = ha
spec.loader.exec_module(ha)

har = ha.Harvest()

app = Flask(__name__)
conf = cfg.Config()


class Webapp:
    """
    Class to set up the data displayed on the web application
    """

    def __init__(self):
        # List of the sensors of the system
        self.sensor_list = conf.sensors
        # List of the sensors node of the system
        self.nodes_list = []
        for elm in conf.nodes:
            self.nodes_list.append(re.search('(\d+)', elm).group())
        # Initialise with the first sensor of the list
        # In order to always display the data of a sensor when starting the website
        self.active_sensor = self.sensor_list[0]

        # Dictionary containing basic solutions to an anomaly
        self.solutions = conf.solutions

        # Initialise with the value 'day'
        # in order to always display the daily data of a sensor when starting the website
        self.timeframe = 'day'

        # Initialise with the value 'all'
        # in order to always display all sensor  when starting the website
        self.node_nb = 'all'

        # Initialise with false value for each timeframe
        # field values become true if lstm has been evaluated on the period in this instance.
        self.eval_lstm= {
        "day":False,
        "week":False,
        "month":False,
        "trimester":False,
        "semester":False,
        "year":False
        }

        # Dataframe used to store the different results for analysis
        self.df = DataFrame()

        self.rules = rules_file.get("RULES")

web = Webapp()


# Home page


@app.route('/')
def index():
    return render_template('index.html')

# Parameters page
@app.route('/parameters/')
def parameters():
    return render_template('parameters.html', rules_data=web.rules)

@app.route('/save_rules/', methods=['POST'])
def save_rules():
    web.rules = request.form["rules"]
    print(web.rules)

    r_file = open(PATH_TO_RULES,"r")
    r_object = json.load(r_file)
    r_file.close
    r_object["RULES"]=web.rules
    r_file = open(PATH_TO_RULES,"w")
    json.dump(r_object,r_file)
    r_file.close
    return redirect("/parameters/")

# Dashboard page


@app.route('/dashboard/')
def dashboard():
    # Retrieves data from the server if necessary
    try :
        if conf.skip_harvest != "True":
            print('Verifying if data are up to date')
            har.fetch()
    except Exception :
        print("Exception found in har.fetch()")
        pass
    # execute the workflow for the analysis
    conf.workflow_start(web.active_sensor, web.timeframe, web.node_nb)

    # Initialise web.df with the results for the analysis of the rules
    path_to_rules = path.join(
        CUR_PATH, 'results', 'rules_anomaly', web.active_sensor, web.timeframe, 'rules_anomaly.json')
    web.df = read_json(path_or_buf=path_to_rules,
                       orient='columns', convert_dates=False)

    # If there is no anomaly
    if web.df.empty:
        titles = 'There are no anomalies for the rules detected on ' + \
                 web.active_sensor + ' for this timeframe'
        solution = None
    else:  # If there are anomalies
        titles = 'False'
        solution = web.solutions[web.active_sensor]

    return render_template('dashboard.html', sensor_plot=web.active_sensor, sensor_button=web.sensor_list,
                           tables=[web.df.to_html(classes='data')], titles=titles, solution=solution,
                           data=web.nodes_list)


""" TO SELECT TEMPERATURE """


@app.route('/temperature/')
def temperature():
    web.active_sensor = web.sensor_list[0]
    return redirect("/dashboard/")


""" TO SELECT HUMIDITY """


@app.route('/humidity/')
def humidity():
    web.active_sensor = web.sensor_list[1]
    return redirect("/dashboard/")


""" TO SELECT LUMINOSITY """


@app.route('/light/')
def light():
    web.active_sensor = web.sensor_list[2]
    return redirect("/dashboard/")


""" TO SELECT PRESENCE """


@app.route('/pir/')
def pir():
    web.active_sensor = web.sensor_list[3]
    return redirect("/dashboard/")


""" TO SELECT SOUND INTENSITY """


@app.route('/sound/')
def sound():
    web.active_sensor = web.sensor_list[4]
    return redirect("/dashboard/")


""" UPDATE THE TIMEFRAME """


@app.route('/timeframe/', methods=['POST'])
def timeframe():
    web.timeframe = request.form["timeframe"]
    return redirect("/dashboard/")

""" TO SELECT THE SENSOR NUMBER """
@app.route('/node_nb/', methods=['GET','POST'])
def node_nb():
    web.node_nb = request.form["node_nb"]
    return redirect("/dashboard")


""" TO DISPLAY THE DATA """


@app.route("/data.png")
def plot_sensor_data():
    # Retrieves the image of the graph of the evolution of the data
    plot = conf.workflow[-1]
    return plot


""" TO DISPLAY THE RESULTS FROM ANALYSIS """


@app.route('/dashboard/rules/')
def show_rules():

    conf.workflow_rule()

    path_to_rules = path.join(
        CUR_PATH, 'results', 'rules_anomaly', web.active_sensor, web.timeframe, 'rules_anomaly.json')
    web.df = read_json(path_or_buf=path_to_rules,
                       orient='columns', convert_dates=False)

    if web.df.empty:
        titles = 'There are no anomalies for the rules detected on ' + \
                 web.active_sensor + ' for this timeframe'
        solution = None
    else:
        titles = 'False'
        solution = web.solutions[web.active_sensor]

    return render_template('dashboard.html', sensor_plot=web.active_sensor, sensor_button=web.sensor_list,
                           tables=[web.df.to_html(classes='data')], titles=titles, solution=solution, data=web.nodes_list)


@app.route('/dashboard/nodes/')
def show_nodes():
    nodes_anomaly = path.join(
        CUR_PATH, 'results', 'nodes_anomaly', web.active_sensor, web.timeframe, 'nodes_anomaly.json')
    web.df = read_json(path_or_buf=nodes_anomaly,
                       orient='columns', convert_dates=False)

    if web.df.empty:
        titles = 'There are no anomalies for nodes detected on ' + \
                 web.active_sensor + ' for this timeframe'
        solution = None
    else:
        titles = 'False'
        solution = web.solutions[web.active_sensor]

    return render_template('dashboard.html', sensor_plot=web.active_sensor, sensor_button=web.sensor_list,
                           tables=[web.df.to_html(classes='data')], titles=titles, solution=solution, data=web.nodes_list)


@app.route('/dashboard/forest/')
def show_forest():

    conf.workflow_forest()

    path_to_forest = path.join(
        CUR_PATH, 'results', 'isolation_forest', web.active_sensor, web.timeframe, 'isolation_forest_mean.json')
    web.df = read_json(path_or_buf=path_to_forest,
                       orient='columns', convert_dates=False)

    if web.df.empty:
        titles = 'There are no outliers detected on ' + \
                 web.active_sensor + ' for this timeframe'
        solution = None
    else:
        titles = 'False'
        solution = web.solutions[web.active_sensor]

    return render_template('dashboard.html', sensor_plot=web.active_sensor, sensor_button=web.sensor_list,
                           tables=[web.df.to_html(classes='data')], titles=titles, solution=solution, data=web.nodes_list)
@app.route('/dashboard/lstm/')
def show_lstm():

    conf.workflow_lstm()

    path_to_lstm = path.join(
        CUR_PATH, 'results', 'lstm', web.active_sensor, web.timeframe, 'lstm_mean.json')
    web.df = read_json(path_or_buf=path_to_lstm,
                       orient='columns', convert_dates=False)

    if web.df.empty:
        titles = 'There are no outliers detected on ' + \
                 web.active_sensor + ' for this timeframe'
        solution = None
    else:
        titles = 'False'
        solution = web.solutions[web.active_sensor]

    return render_template('dashboard.html', sensor_plot=web.active_sensor, sensor_button=web.sensor_list,
                           tables=[web.df.to_html(classes='data')], titles=titles, solution=solution, data=web.nodes_list)




if __name__ == "__main__":
    app.run(debug=True)
