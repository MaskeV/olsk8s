package com.apmosys.aks.Repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.apmosys.aks.Entity.NodeMetadata;
import java.util.List;

@Repository
public interface NodeMetadataRepository extends JpaRepository<NodeMetadata, Integer> {
    List<NodeMetadata> findByApplicationAppID(int appID);
}
