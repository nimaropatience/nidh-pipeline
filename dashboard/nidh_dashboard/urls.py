from django.urls import path

from coverage import views

urlpatterns = [
    path("", views.index, name="index"),
]
