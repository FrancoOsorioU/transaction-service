package emeal.nttdata.transactionservice.redis;

import emeal.nttdata.transactionservice.dto.AccountConfigCache;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.StringRedisSerializer;

@Configuration
public class RedisConfig {

    @Bean
    public ReactiveRedisTemplate<String, AccountConfigCache> accountConfigRedisTemplate(
            ReactiveRedisConnectionFactory factory
    ) {
        Jackson2JsonRedisSerializer<AccountConfigCache> serializer =
                new Jackson2JsonRedisSerializer<>(AccountConfigCache.class);

        RedisSerializationContext<String, AccountConfigCache> context =
                RedisSerializationContext
                        .<String, AccountConfigCache>newSerializationContext(new StringRedisSerializer())
                        .value(serializer)
                        .build();

        return new ReactiveRedisTemplate<>(factory, context);
    }
}
