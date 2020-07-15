# -*- coding:utf-8 -*-

import analyser
import config as cfg

from flask import Flask, render_template, request, redirect
from flask_sqlalchemy import SQLAlchemy
import io

app = Flask(__name__)

app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///posts.db'
db = SQLAlchemy(app)

class Webapp(cfg.Config):
    def __init__(self):
        super.__init__()
        self.sensors = "temperature"
# Initialise with "temperature" in order to always display the data of temperature sensors when starting the website

web = Webapp()




""" DATABASE WITH THE LIST OF RULES FOR EACH SENSORS
class DB_R(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    sensor = db.Column(db.String(20), nullable=False)
    rule = db.Column(db.Text, nullable=False)
    
    def __repr__(self):
        return 'Rule ' + str(self.id) 
"""

""" DATABASE WITH THE LIST OF SOLUTIONS FOR EACH ANOMALIES 
class DB_S(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    issue = db.Column(db.String(20), nullable=False)
    solution = db.Column(db.Text, nullable=False)
    
    def __repr__(self):
        return 'Solution ' + str(self.id) 
"""


@app.route('/')
def index():
    return render_template('index.html')


@app.route('/dashboard/')
def dashboard():
    sen = web.sensors
    return render_template('dashboard.html', sensor_button=sen)


""" TO DISPLAY TEMPERATURE """


@app.route('/temperature/')
def temperature():
    web.sensors = "temperature"
    return redirect("/dashboard/")


@app.route("/temperature.png")
def plot_temperature():
    plot = analyser.analyse(web.sensors)
    return plot


""" TO DISPLAY HUMIDITY """


@app.route('/humidity/')
def humidity():
    web.sensors = "humidity"
    return redirect("/dashboard/")


@app.route("/humidity.png")
def plot_humidity():
    plot = analyser.analyse(web.sensors)
    return plot


""" TO DISPLAY LUMINOSITY """


@app.route('/light/')
def light():
    web.sensors = "light"
    return redirect("/dashboard/")


@app.route("/light.png")
def plot_light():
    plot = analyser.analyse(web.sensors)
    return plot


""" TO DISPLAY PRESENCE """


@app.route('/pir/')
def pir():
    web.sensors = "pir"
    return redirect("/dashboard/")


@app.route("/pir.png")
def plot_pir():
    plot = analyser.analyse(web.sensors)
    return plot


""" TO DISPLAY SOUND INTENSITY """


@app.route('/sound/')
def sound():
    web.sensors = "sound"
    return redirect("/dashboard/")


@app.route("/sound.png")
def plot_sound():
    plot = analyser.analyse(web.sensors)
    return plot


""" TEST PAGE """


@app.route("/test/")
def test():
    return web.sensors


if __name__ == "__main__":
    #cfg.workflow()
    app.run(debug=True)
