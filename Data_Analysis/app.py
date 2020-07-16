# -*- coding:utf-8 -*-

import analyser
import config as cfg

from flask import Flask, render_template, request, redirect
from flask_sqlalchemy import SQLAlchemy

app = Flask(__name__)
conf = cfg.Config()

class Webapp:
    def __init__(self):
        self.sensor_list = conf.sensors
        # Initialise with the first sensor of the list in order to always display the data of a sensor when starting the website
        self.active_sensor = self.sensor_list[0]       
        
web = Webapp()

@app.route('/')
def index():
    return render_template('index.html')


@app.route('/dashboard/')
def dashboard():
    sensor_to_display = web.active_sensor
    sen_list = web.sensor_list
    
    return render_template('dashboard.html', sensor_plot=sensor_to_display, sensor_button=sen_list)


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


""" TO DISPLAY THE DATA """
@app.route("/data.png")
def plot_sensordata():
    plot = analyser.analyse(web.active_sensor)
    return plot

""" TEST PAGE - only for prototyping purpose"""
@app.route("/test/")
def test():
    return web.active_sensor


if __name__ == "__main__":
    app.run(debug=True)
