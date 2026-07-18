package victor.training.spring.api;


import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.observability.micrometer.Micrometer;
import reactor.core.publisher.Mono;
import victor.training.spring.lib.BlockingLib;
import reactor.core.scheduler.Schedulers;
import victor.training.spring.sql.Comment;
import victor.training.spring.sql.CommentRepo;
import victor.training.spring.sql.Post;
import victor.training.spring.sql.PostRepo;

import java.time.Duration;

@Slf4j
@RestController
@RequiredArgsConstructor
public class UC5_CreateComment {
  private final PostRepo postRepo;
  private final CommentRepo commentRepo;
//  private final RestClient restClient;
  private final WebClient webClient;
  private final MeterRegistry meterRegistry;
  private final ReactiveStringRedisTemplate redisTemplate;

  public record CreateCommentRequest(String comment, String name) {
  }

  @PostMapping("posts/{postId}/comments")
  public Mono<Void> createComment(@PathVariable long postId, @RequestBody CreateCommentRequest request) {
    return postRepo.findById(postId)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Post not found")))
            .filterWhen(post -> Mono.zip(
                    isUnlockedCached(post.authorId()),
                    isSafeBlocking(post.body(), request.comment()),
                    Boolean::logicalAnd))
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Comment Rejected")))
            .map(post -> new Comment(post.id(), request.comment(), request.name()))
            .flatMap(commentRepo::save)
            .then();

//    Mono<Post> postMono = postRepo.findById(postId)
//    .single()
//    .cache(); // with cache(), if others subscribers subscriber to the postMono,
//                 the value will be cached and not re-fetched from the database.
//                 This is useful if you want to avoid multiple database calls for the same post.
//                  without it, every time that has a new subscription, will fetch the database
//
//    Mono<Boolean> safeMono = postMono.flatMap(post -> isSafe(post.body(), request.comment())); // 3º subscription, fetches the post from the database (with cache())
//    Mono<Boolean> unlockedMono = postMono.flatMap(post -> isUnlocked(post.authorId())); //2º subscription, fetches the post from the database
//
//    Mono<Boolean> safeToSaveMono = Mono.zip(
//            safeMono,
//            unlockedMono,
//            (a, b) -> a && b
//    );
//
//    Mono<Boolean> bMono = safeToSaveMono
//            .filter(Boolean.TRUE::equals)
//            .switchIfEmpty(Mono.error(new IllegalArgumentException("Comment Rejected")));
//
//    return Mono.zip(
//            postMono, //1º subscription, fetches the post from the database
//            bMono,
//            (post, b) -> commentRepo.save(new Comment(post.id(), request.comment(), request.name()))
//    ).flatMap(commentMono -> commentMono);
  }

//  private boolean isUnlockedCached(long authorId) {
//    String cacheKey = "web:author-unlocked:" + authorId;
//    String cachedValue = redisTemplate.opsForValue().get(cacheKey);
//    if (cachedValue != null) {
//      log.info("Redis cache hit for author-unlocked:{}", authorId);
//      return Boolean.parseBoolean(cachedValue);
//    }
//
//    log.info("Redis cache miss for author-unlocked:{}", authorId);
//    boolean result = isUnlocked(authorId);
//    redisTemplate.opsForValue().set(cacheKey, String.valueOf(result), Duration.ofMinutes(10));
//    return result;
//  }

  private Mono<Boolean> isUnlockedCached(long authorId) {
    var key = "web:author-unlocked:" + authorId;
    return redisTemplate.opsForValue()
            .get(key)
            .flatMap(unlockedCache -> {
              log.info("Unlocked cache={} for authorId={}", unlockedCache, authorId);
              return Mono.just(Boolean.parseBoolean(unlockedCache));
            })
            .switchIfEmpty(Mono.defer(() -> {
              log.info("Unlocked cache MISS for authorId={}", authorId);
              return isUnlocked(authorId)
                      .flatMap(unlocked -> redisTemplate.opsForValue()
                              .set(key, String.valueOf(unlocked), Duration.ofMinutes(10))
                              .thenReturn(unlocked));
            }));

  }

  private Mono<Boolean> isUnlocked(long authorId) {
    return webClient.get()
        .uri("http://localhost:9999/author/{authorId}/comments-allowed", authorId)
        .retrieve()
        .bodyToMono(String.class)
        .name("isUnlocked")
        .tap(Micrometer.metrics(meterRegistry))
        .checkpoint("isUnlocked")
        .map(Boolean::parseBoolean);
//    return Boolean.parseBoolean(result);
  }

  private Mono<Boolean> isSafeBlocking(String postBody, String comment) {
    // use Mono.callable(...) and Schedulers.boundedElastic() when dealing with blocking code
    // use  Schedulers.boundedElastic() with I/O blocking code and Schedulers.parallel() with CPU blocking code
    return Mono.fromCallable(() -> BlockingLib.isSafe(postBody,  comment))
            .subscribeOn(Schedulers.boundedElastic());
  }

  private Mono<Boolean> isSafe(String postBody, String comment) {
    return webClient.post()
            .uri("http://localhost:9999/safety-check")
            .retrieve()
            .bodyToMono(String.class)
            .map("OK"::equalsIgnoreCase);
  }


}
