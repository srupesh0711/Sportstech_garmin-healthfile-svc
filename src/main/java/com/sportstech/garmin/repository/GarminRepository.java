package com.sportstech.garmin.repository;

import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.garmin.Garmin;

@RepositoryRestResource(exported = false)
public interface GarminRepository extends SportstechRepository<Garmin, Long> {

	@Query(value = "SELECT * FROM garmin WHERE user_id = :userId AND status = :status", nativeQuery = true)
	Optional<Garmin> findByUserIdAndStatus(@Param("userId") Long userId, @Param("status") String status);

	@Query(value = "SELECT * FROM garmin WHERE garmin_user_id = :garminUserId AND status = :status", nativeQuery = true)
	Optional<Garmin> findByGarminUserIdAndStatus(String garminUserId, String status);

	@Query(value = "SELECT * FROM garmin WHERE garmin_user_id = :garminUserId ORDER BY created_date DESC LIMIT 1", nativeQuery = true)
	Optional<Garmin> findByGarminUserId(@Param("garminUserId") String garminUserId);

}
