# Showcase

Every image is real program output, generated offline with no network and no keys. Test data is invented and keeps the real upstream layout.

```sh
docs/showcase/make-screenshots.sh           # both stages
docs/showcase/make-screenshots.sh --text    # run the commands (needs cargo)
docs/showcase/make-screenshots.sh --render  # SVG and PNG (needs rsvg-convert, from librsvg)
```

## Events and deaths by country from invented releases

```sh
cargo run -q --example showcase
```

![Events and deaths by country from invented releases](showcase/showcase.png)

## Historical conflict-years from an invented release

```sh
cargo run -q --example showcase_history
```

![Historical conflict-years from an invented release](showcase/showcase_history.png)
