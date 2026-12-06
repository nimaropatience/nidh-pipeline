"""Settings for the NIDH dashboard.

The dashboard has no database of its own. It only asks the read API for data,
so every request still goes through the API key check, the role check and the
audit log in api/read.py.
"""
import os

SECRET_KEY = os.environ.get("DJANGO_SECRET_KEY", "mock-dashboard-secret-not-real")
DEBUG = False
ALLOWED_HOSTS = ["*"]          # prototype on a laptop only

INSTALLED_APPS = ["coverage"]
MIDDLEWARE = []
ROOT_URLCONF = "nidh_dashboard.urls"
WSGI_APPLICATION = "nidh_dashboard.wsgi.application"
DATABASES = {}                 # no database, data comes from the API

TEMPLATES = [{
    "BACKEND": "django.template.backends.django.DjangoTemplates",
    "APP_DIRS": True,          # looks in coverage/templates/
    "OPTIONS": {},
}]

TIME_ZONE = "Africa/Kampala"
USE_TZ = True

# the two API instances, the second one is used if the first is down
API_URLS = os.environ.get("API_URLS", "http://localhost:8001,http://localhost:8002").split(",")
