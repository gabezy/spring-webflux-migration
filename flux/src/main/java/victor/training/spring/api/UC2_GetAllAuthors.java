package victor.training.spring.api;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import victor.training.spring.mongo.Author;
import victor.training.spring.mongo.AuthorRepo;

@Slf4j
@RestController
@RequiredArgsConstructor
public class UC2_GetAllAuthors {
  private final AuthorRepo authorRepo; // MongoDB
  private final ContactApi contactApi;

  @PostConstruct
  public void insertInitialDataInMongo() {
    // this save will never happen if nothing subscribes to the Mono, either via subscribe() or block()
    // also it isn't a good practice to subscriber/block a subscription directly, only in a few cases like this one (startup/job)
    authorRepo.save(new Author(1000L, "John DOE", "Long description"))
            .doOnSubscribe(s -> log.info("Inserting initial data in Mongo"))
            .block(); // OK at startup, in the main thread
  }

  public record GetAuthorsResponse(long id, String name, String email, String bio) {
    GetAuthorsResponse(Author author, String email) {
      this(author.id(), author.name(),email, author.bio());
    }
  }
  
  @GetMapping("authors")
  public Flux<GetAuthorsResponse> getAllAuthors() {
    return authorRepo.findAll()
            .flatMap(this::toDto);

//    return authorRepo.findAll().stream().map(author -> new GetAuthorsResponse(author, contactApi.fetchEmail(author.id()))).collect(Collectors.toList());
  }

  private Mono<GetAuthorsResponse> toDto(Author author) {
    return contactApi.fetchEmail(author.id())
            .map(email -> new GetAuthorsResponse(author, email));
  }

  @Component
  @RequiredArgsConstructor
  public static class ContactApi {
    private final WebClient webClient;

    @Cacheable("author-emails")
    public Mono<String> fetchEmail(long authorId) {
      return webClient.get()
              .uri("http://localhost:9999/contact/{authorId}/email", authorId)
              .retrieve()
              .bodyToMono(String.class)
              .doOnSubscribe(s -> log.info("Retrieving email for author {}", authorId))
              .doOnNext(email -> log.info("Retrieved email for author {}: {}", authorId, email));

//      return webClient.get()
//          .uri("http://localhost:9999/contact/{authorId}/email", authorId)
//          .retrieve()
//          .body(String.class);
    }
  }
}
