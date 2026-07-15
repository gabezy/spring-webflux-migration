package victor.training.spring.api;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;
import victor.training.spring.api.UC3_GetPostDetails.GetPostDetailsResponse.CommentResponse;
import victor.training.spring.sql.Comment;
import victor.training.spring.sql.CommentRepo;
import victor.training.spring.sql.Post;
import victor.training.spring.sql.PostRepo;

import java.util.List;

@Slf4j
@RestController
@RequiredArgsConstructor
public class UC3_GetPostDetails {
  private final PostRepo postRepo;
  private final CommentRepo commentRepo;

  public record GetPostDetailsResponse(long id, String title, String body, List<CommentResponse> comments) {
    GetPostDetailsResponse(Post post, List<CommentResponse> comments) {
      this(post.id(), post.title(), post.body(), comments);
    }

    public record CommentResponse(String text, String name) {
      CommentResponse(Comment comment) {
        this(comment.comment(), comment.name());
      }
    }
  }

  @GetMapping("posts/{postId}")
  public Mono<GetPostDetailsResponse> getPostDetails(@PathVariable long postId) {
    // with this approach, the operations are sequential, first the post is fetched, then the comments.
    // If the post is not found, the comments are not fetched.
//    return postRepo.findById(postId).flatMap(this::getPostDetails);

    // This approach, the post and comments are fetched in parallel, and the result is combined.
    // If the post is not found, the comments are still fetched, but the result will be an error.
    return Mono.zip(
            postRepo.findById(postId),
            commentRepo.findByPostId(postId)
                    .map(CommentResponse::new)
                    .collectList(),
            GetPostDetailsResponse::new
    ).switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND, "Post not found with id: " + postId)));

//    Post post = postRepo.findById(postId).orElseThrow();
//    List<CommentResponse> comments = commentRepo.findByPostId(postId).stream()
//        .map(CommentResponse::new)
//        .toList();
//    return new GetPostDetailsResponse(post, comments);
  }

//  private Mono<GetPostDetailsResponse> getPostDetails(Post post) {
//    return commentRepo.findByPostId(post.id())
//            .map(CommentResponse::new)
//            .collectList()
//            .map(commentResponses -> new GetPostDetailsResponse(post, commentResponses));
//  }

}
