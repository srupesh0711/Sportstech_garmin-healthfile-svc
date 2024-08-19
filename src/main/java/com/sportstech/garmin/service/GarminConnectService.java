package com.sportstech.garmin.service;

import com.sportstech.model.healthfile.garmin.Garmin;

public interface GarminConnectService {

	String getGarminUser(Garmin garmin);

	String disconnect(Garmin garmin);

}
