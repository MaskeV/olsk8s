package com.apmosys.aks.Repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.apmosys.aks.Entity.ClusterMetadata;

@Repository
public interface ClusterMetadataRepository extends JpaRepository<ClusterMetadata, Integer> {
}
