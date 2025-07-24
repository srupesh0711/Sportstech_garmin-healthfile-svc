package com.sportstech.garmin.repository;

import java.time.LocalDateTime;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.garmin.GarminAggregatedData;

@RepositoryRestResource(exported = false)
public interface GarminAggregatedDataRepository extends SportstechRepository<GarminAggregatedData, Long> {

	@Query(value = "SELECT * FROM garmin_aggregated_data WHERE user_id = :userId AND local_date_time = :time", nativeQuery = true)
	Optional<GarminAggregatedData> findByUserIdAndTime(@Param("userId") Long userId, @Param("time") LocalDateTime time);

}
