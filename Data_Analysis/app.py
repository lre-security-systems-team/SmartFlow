# -*- coding:utf-8 -*-

from flask import Flask, render_template, request, redirect
#from flask_sqlalchemy import SQLAlchemy
import io

import analyser

app = Flask(__name__)

class Webapp:
    def __init__(self):
        self.capteurs = "temperature"

web = Webapp()
        
# app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///posts.db'
# db = SQLAlchemy(app)


""" BASE DE DONNÉES AVEC LA LISTE DES REGLES POUR CHAQUES CAPTEURS
class DB_R(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    captor = db.Column(db.String(20), nullable=False)
    rule = db.Column(db.Text, nullable=False)
    
    def __repr__(self):
        return 'Rule ' + str(self.id) 
"""

""" BASE DE DONNÉES AVEC LA LISTE DES SOLUTIONS POUR CHAQUES ANOMALIES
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
    cap = web.capteurs
    return render_template('dashboard.html', capteur=cap)


"""POUR AFFICHER LA TEMPERATURE"""

@app.route('/temperature/')
def temperature():
    web.capteurs = "temperature"
    return redirect("/dashboard/") 
    

@app.route("/temperature.png")
def plot_temperature():
    plot = analyser.analyse(web.capteurs)
    return plot


""" POUR AFFICHER L'HUMIDITÉ """

@app.route('/humidity/')
def humidity():
    web.capteurs = "humidity"
    return redirect("/dashboard/")
    
@app.route("/humidity.png")
def plot_humidity():
    plot = analyser.analyse(web.capteurs)
    return plot


""" POUR AFFICHER LA LUMINOSITÉ """

@app.route('/light/')
def light():
    web.capteurs = "light"
    return redirect("/dashboard/")   

@app.route("/light.png")
def plot_light():
    plot = analyser.analyse(web.capteurs)
    return plot


""" POUR AFFICHER LES PRESENCES """

@app.route('/pir/')
def pir():
    web.capteurs = "pir"
    return redirect("/dashboard/")

@app.route("/pir.png")
def plot_pir():
    plot = analyser.analyse(web.capteurs)
    return plot


""" POUR AFFICHER L'INTENSITÉ SONORE """

@app.route('/sound/')
def sound():
    web.capteurs = "sound"
    return redirect("/dashboard/")

@app.route("/sound.png")
def plot_sound():
    plot = analyser.analyse(web.capteurs)
    return plot


""" PAGE DE TESTS """
@app.route("/test/")
def test():
    return web.capteurs

if __name__ == "__main__":
    app.run(debug=True)