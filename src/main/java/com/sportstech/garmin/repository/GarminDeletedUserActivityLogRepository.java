package com.sportstech.garmin.repository;

import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.garmin.GarminDeletedUserActivityLog;

@RepositoryRestResource(exported = false)
public interface GarminDeletedUserActivityLogRepository
		extends SportstechRepository<GarminDeletedUserActivityLog, Long> {

}
