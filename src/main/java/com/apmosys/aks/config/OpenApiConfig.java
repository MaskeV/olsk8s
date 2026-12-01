package com.apmosys.aks.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.Contact;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI aksOpenAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("AKS Service API")
                        .description("API for Azure Kubernetes Service monitoring and management")
                        .version("0.0.1")
                        .contact(new Contact()
                                .name("Apmosys")
                                .url("https://www.apmosys.com")));
    }
}
