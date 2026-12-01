package com.apmosys.aks;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;

@SpringBootApplication
@EnableDiscoveryClient
public class AksServiceApplication {

	public static void main(String[] args) {
		SpringApplication.run(AksServiceApplication.class, args);
		System.out.println(" ----- AKS Service Running Good ----- ");
	}

}
