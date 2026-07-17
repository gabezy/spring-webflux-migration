package victor.training.spring.api;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.rabbitmq.OutboundMessage;
import reactor.rabbitmq.SendOptions;
import reactor.rabbitmq.Sender;
import victor.training.spring.sql.Comment;
import victor.training.spring.sql.CommentRepo;
import victor.training.spring.sql.Post;
import victor.training.spring.sql.PostRepo;

import static java.time.LocalDateTime.now;

@Slf4j
@RestController
@RequiredArgsConstructor
public class UC4_CreatePost {
  private final PostRepo postRepo;
  private final CommentRepo commentRepo;

  public record CreatePostRequest(String title, String body, Long authorId) {
    Post toPost() {
      return new Post().title(title).body(body).authorId(authorId);
    }
  }

  @PostMapping("posts")
  @PreAuthorize("isAuthenticated()")
  @Transactional
  public Mono<Void> createPost(@RequestBody CreatePostRequest request) {
    return postRepo.save(request.toPost())
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Post could not be created")))
            // parallel execution of creating the initial comment and sending the event
            .flatMap(post -> Mono.when(
                    createInitialComment(post.id(), request.title()).flatMap(commentRepo::save),
                    sendPostCreatedEvent("Post created: " + post.id())
            ));

//    return postRepo.save(request.toPost())
//            .delayUntil(post -> createInitialComment(post.id(), request.title()).
//                    flatMap(commentRepo::save)
//            ).flatMap(post -> sendPostCreatedEvent("Post created: " + post.id()))
//            .then();

//    Post post = postRepo.save(request.toPost());
//    commentRepo.save(createInitialComment(post.id(), request.title()));
//    sendPostCreatedEvent("Post created: " + post.id());
  }
  // TODO triangle

  private static Mono<Comment> createInitialComment(long postId, String postTitle) {
    return ReactiveSecurityContextHolder.getContext()
            .map(SecurityContext::getAuthentication)
            .map(Authentication::getName)
            .map(loggedInUser -> new Comment(postId, "Posted on " + now() + ": " + postTitle, loggedInUser));
  }

//  private final RabbitTemplate rabbitTemplate;
  private final Sender sender;
  private Mono<Void> sendPostCreatedEvent(String message) {
    log.info("Sending message: " + message);
    var outboundMessage = new OutboundMessage("", "post-created-event", message.getBytes());
    return sender.sendWithPublishConfirms(Mono.just(outboundMessage), new SendOptions())
            .then()
            .doOnError(e -> log.error("Failed to send message: " + message, e))
            .onErrorResume(e -> Mono.empty());
  }
}
