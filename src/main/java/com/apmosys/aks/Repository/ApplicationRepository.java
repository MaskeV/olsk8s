package com.apmosys.aks.Repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.apmosys.aks.Entity.ApplicationMaster;


import java.util.List;

public interface ApplicationRepository extends JpaRepository<ApplicationMaster, Integer> {
    List<ApplicationMaster> findByApplicationType(String applicationType);
}
